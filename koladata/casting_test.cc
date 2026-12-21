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
#include "koladata/casting.h"

#include <cstdint>
#include <optional>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/quote.h"
#include "arolla/util/bytes.h"
#include "arolla/util/init_arolla.h"
#include "arolla/util/meta.h"
#include "arolla/util/text.h"
#include "arolla/util/unit.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/op_utils/deep_cast.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/schema_utils.h"
#include "koladata/internal/testing/deep_op_utils.h"
#include "koladata/internal/testing/matchers.h"
#include "koladata/object_factories.h"
#include "koladata/test_utils.h"
#include "koladata/testing/matchers.h"

namespace koladata {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::koladata::internal::ObjectId;
using ::koladata::internal::testing::DataBagEqual;
using ::koladata::testing::IsEquivalentTo;
using ::testing::AllOf;
using ::testing::ContainsRegex;
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::IsSupersetOf;

using internal::testing::deep_op_utils::DeepOpTest;
using internal::testing::deep_op_utils::test_param_values;

class DeepCastingTest : public DeepOpTest {};

INSTANTIATE_TEST_SUITE_P(MainOrFallback, DeepCastingTest,
                         ::testing::ValuesIn(test_param_values));

// Returns the set of DTypes that implicitly casts to `dtype`.
const absl::flat_hash_set<schema::DType>& GetDTypesCastableTo(
    schema::DType dtype) {
  static absl::NoDestructor<
      absl::flat_hash_map<schema::DType, absl::flat_hash_set<schema::DType>>>
      lower_bounds([] {
        absl::flat_hash_map<schema::DType, absl::flat_hash_set<schema::DType>>
            lower_bounds;
        arolla::meta::foreach_type(
            schema::supported_dtype_values(), [&](auto tpe1) {
              using T1 = typename decltype(tpe1)::type;
              auto dtype_1 = schema::GetDType<T1>();
              arolla::meta::foreach_type(
                  schema::supported_dtype_values(), [&](auto tpe2) {
                    using T2 = typename decltype(tpe2)::type;
                    auto dtype_2 = schema::GetDType<T2>();
                    auto maybe_schema =
                        schema::CommonSchema(internal::DataItem(dtype_1),
                                             internal::DataItem(dtype_2));
                    if (maybe_schema.ok() &&
                        *maybe_schema == internal::DataItem(dtype_1)) {
                      lower_bounds[dtype_1].insert(dtype_2);
                    }
                  });
            });
        return lower_bounds;
      }());
  return lower_bounds->at(dtype);
};

struct CastingTestCase {
  DataSlice input;
  DataSlice output;
};

// Asserts that all DTypes that can be implicitly cast to `dtype` are tested.
void AssertLowerBoundDTypesAreTested(
    schema::DType dtype, const std::vector<CastingTestCase>& test_cases) {
  absl::flat_hash_set<schema::DType> tested_slice_dtypes;
  absl::flat_hash_set<schema::DType> tested_item_dtypes;
  for (const auto& test_case : test_cases) {
    auto schema = test_case.input.GetSchemaImpl();
    if (!schema.holds_value<schema::DType>()) {
      continue;
    }
    auto dtype = schema.value<schema::DType>();
    if (test_case.input.is_item()) {
      tested_item_dtypes.insert(dtype);
    } else {
      tested_slice_dtypes.insert(dtype);
    }
  }
  ASSERT_THAT(tested_slice_dtypes, IsSupersetOf(GetDTypesCastableTo(dtype)));
  ASSERT_THAT(tested_item_dtypes, IsSupersetOf(GetDTypesCastableTo(dtype)));
}

using CastingToInt32Test = ::testing::TestWithParam<CastingTestCase>;
using CastingToInt64Test = ::testing::TestWithParam<CastingTestCase>;
using CastingToFloat32Test = ::testing::TestWithParam<CastingTestCase>;
using CastingToFloat64Test = ::testing::TestWithParam<CastingTestCase>;
using CastingToNoneTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToExprTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToStrTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToBytesTest = ::testing::TestWithParam<CastingTestCase>;
using CastingDecodeTest = ::testing::TestWithParam<CastingTestCase>;
using CastingEncodeTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToMaskTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToBoolTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToItemIdTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToEntityTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToSchemaTest = ::testing::TestWithParam<CastingTestCase>;
using CastingToObjectTest = ::testing::TestWithParam<CastingTestCase>;

TEST_P(CastingToInt32Test, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto int32_slice, ToInt32(input));
  EXPECT_THAT(int32_slice, IsEquivalentTo(output));
}

TEST_P(CastingToInt32Test, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kInt32)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToInt32TestSuite, CastingToInt32Test, ::testing::ValuesIn([] {
      arolla::InitArolla();
      auto int32_slice =
          test::DataSlice<int>({1, 2, std::nullopt}, schema::kInt32);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kInt32)},
          {int32_slice, int32_slice},
          {test::DataSlice<int64_t>({1, 2, std::nullopt}, schema::kInt64),
           int32_slice},
          {test::DataSlice<float>({1.0f, 2.0f, std::nullopt}, schema::kFloat32),
           int32_slice},
          {test::DataSlice<double>({1.0, 2.0, std::nullopt}, schema::kFloat64),
           int32_slice},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kBool),
           test::DataSlice<int>({1, 0, std::nullopt}, schema::kInt32)},
          {test::DataSlice<arolla::Text>({"1", "2", std::nullopt},
                                         schema::kString),
           int32_slice},
          {test::DataSlice<arolla::Bytes>({"1", "2", std::nullopt},
                                          schema::kBytes),
           int32_slice},
          {test::DataSlice<int64_t>({1, 2, std::nullopt}, schema::kObject),
           int32_slice},
          {test::MixedDataSlice<int, int64_t>({1, std::nullopt, std::nullopt},
                                              {std::nullopt, 2, std::nullopt}),
           int32_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kInt32)},
          {test::DataItem(1, schema::kInt32),
           test::DataItem(1, schema::kInt32)},
          {test::DataItem(int64_t{1}, schema::kInt64),
           test::DataItem(1, schema::kInt32)},
          {test::DataItem(1.0f, schema::kFloat32),
           test::DataItem(1, schema::kInt32)},
          {test::DataItem(1.0, schema::kFloat64),
           test::DataItem(1, schema::kInt32)},
          {test::DataItem(true, schema::kBool),
           test::DataItem(1, schema::kInt32)},
          {test::DataItem(arolla::Text("1"), schema::kString),
           test::DataItem(1, schema::kInt32)},
          {test::DataItem(arolla::Bytes("1"), schema::kBytes),
           test::DataItem(1, schema::kInt32)},
          {test::DataItem(1, schema::kObject),
           test::DataItem(1, schema::kInt32)},
      };
      AssertLowerBoundDTypesAreTested(schema::kInt32, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, Int32Negative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kInt32)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(internal::AllocateExplicitSchema()),
      internal::DataItem(schema::kInt32)));
}

TEST(Casting, Int32Errors) {
  EXPECT_THAT(
      ToInt32(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                            schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to INT32 is not supported"));
  EXPECT_THAT(ToInt32(test::MixedDataSlice<int64_t, arolla::Unit>(
                  {1, std::nullopt, std::nullopt},
                  {std::nullopt, arolla::kUnit, std::nullopt})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to INT32 is not supported"));
  EXPECT_THAT(
      ToInt32(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to INT32 is not supported"));
  EXPECT_THAT(ToInt32(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to INT32 is not supported"));
  EXPECT_THAT(ToInt32(test::DataItem(arolla::Text("1.5"), schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "unable to parse INT32: '1.5'"));
  // From entity error.
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity, EntityCreator::FromAttrs(db, {"a"}, {test::DataItem(1)}));
  EXPECT_THAT(ToInt32(entity),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting a DataSlice with schema ENTITY(a=INT32) to "
                       "INT32 is not supported"));
}

TEST_P(CastingToInt64Test, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto int64_slice, ToInt64(input));
  EXPECT_THAT(int64_slice, IsEquivalentTo(output));
}

TEST_P(CastingToInt64Test, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kInt64)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToInt64TestSuite, CastingToInt64Test, ::testing::ValuesIn([] {
      auto int64_slice =
          test::DataSlice<int64_t>({1, 2, std::nullopt}, schema::kInt64);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kInt64)},
          {test::DataSlice<int>({1, 2, std::nullopt}, schema::kInt32),
           int64_slice},
          {int64_slice, int64_slice},
          {test::DataSlice<float>({1.0f, 2.0f, std::nullopt}, schema::kFloat32),
           int64_slice},
          {test::DataSlice<double>({1.0, 2.0, std::nullopt}, schema::kFloat64),
           int64_slice},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kBool),
           test::DataSlice<int64_t>({1, 0, std::nullopt}, schema::kInt64)},
          {test::DataSlice<arolla::Text>({"1", "2", std::nullopt},
                                         schema::kString),
           int64_slice},
          {test::DataSlice<arolla::Bytes>({"1", "2", std::nullopt},
                                          schema::kBytes),
           int64_slice},
          {test::DataSlice<int>({1, 2, std::nullopt}, schema::kObject),
           int64_slice},
          {test::MixedDataSlice<int, int64_t>({1, std::nullopt, std::nullopt},
                                              {std::nullopt, 2, std::nullopt}),
           int64_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kInt64)},
          {test::DataItem(1, schema::kInt32),
           test::DataItem(int64_t{1}, schema::kInt64)},
          {test::DataItem(int64_t{1}, schema::kInt64),
           test::DataItem(int64_t{1}, schema::kInt64)},
          {test::DataItem(1.0f, schema::kFloat32),
           test::DataItem(int64_t{1}, schema::kInt64)},
          {test::DataItem(1.0, schema::kFloat64),
           test::DataItem(int64_t{1}, schema::kInt64)},
          {test::DataItem(true, schema::kBool),
           test::DataItem(int64_t{1}, schema::kInt64)},
          {test::DataItem(arolla::Text("1"), schema::kString),
           test::DataItem(int64_t{1}, schema::kInt64)},
          {test::DataItem(arolla::Bytes("1"), schema::kBytes),
           test::DataItem(int64_t{1}, schema::kInt64)},
          {test::DataItem(1, schema::kObject),
           test::DataItem(int64_t{1}, schema::kInt64)},
      };
      AssertLowerBoundDTypesAreTested(schema::kInt64, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, Int64Negative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kInt64)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(internal::AllocateExplicitSchema()),
      internal::DataItem(schema::kInt64)));
}

TEST(Casting, Int64Errors) {
  EXPECT_THAT(
      ToInt64(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                            schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to INT64 is not supported"));
  EXPECT_THAT(ToInt64(test::MixedDataSlice<int64_t, arolla::Unit>(
                  {1, std::nullopt, std::nullopt},
                  {std::nullopt, arolla::kUnit, std::nullopt})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to INT64 is not supported"));
  EXPECT_THAT(
      ToInt64(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to INT64 is not supported"));
  EXPECT_THAT(ToInt64(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to INT64 is not supported"));
  EXPECT_THAT(ToInt64(test::DataItem(arolla::Text("1.5"), schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "unable to parse INT64: '1.5'"));
}

TEST_P(CastingToFloat32Test, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto float32_slice, ToFloat32(input));
  EXPECT_THAT(float32_slice, IsEquivalentTo(output));
}

TEST_P(CastingToFloat32Test, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kFloat32)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToFloat32TestSuite, CastingToFloat32Test, ::testing::ValuesIn([] {
      auto float32_slice =
          test::DataSlice<float>({1.0f, 2.0f, std::nullopt}, schema::kFloat32);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kFloat32)},
          {test::DataSlice<int>({1, 2, std::nullopt}, schema::kInt32),
           float32_slice},
          {test::DataSlice<int64_t>({1, 2, std::nullopt}, schema::kInt64),
           float32_slice},
          {float32_slice, float32_slice},
          {test::DataSlice<double>({1.0, 2.0, std::nullopt}, schema::kFloat64),
           float32_slice},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kBool),
           test::DataSlice<float>({1.0f, 0.0f, std::nullopt},
                                  schema::kFloat32)},
          {test::DataSlice<arolla::Text>({"1.0", "2", std::nullopt},
                                         schema::kString),
           float32_slice},
          {test::DataSlice<arolla::Bytes>({"1.0", "2", std::nullopt},
                                          schema::kBytes),
           float32_slice},
          {test::DataSlice<int64_t>({1, 2, std::nullopt}, schema::kObject),
           float32_slice},
          {test::MixedDataSlice<int, float>({1, std::nullopt, std::nullopt},
                                            {std::nullopt, 2.0f, std::nullopt}),
           float32_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kFloat32)},
          {test::DataItem(1, schema::kInt32),
           test::DataItem(1.0f, schema::kFloat32)},
          {test::DataItem(int64_t{1}, schema::kInt64),
           test::DataItem(1.0f, schema::kFloat32)},
          {test::DataItem(1.0f, schema::kFloat32),
           test::DataItem(1.0f, schema::kFloat32)},
          {test::DataItem(1.0, schema::kFloat64),
           test::DataItem(1.0f, schema::kFloat32)},
          {test::DataItem(true, schema::kBool),
           test::DataItem(1.0f, schema::kFloat32)},
          {test::DataItem(arolla::Text("1.0"), schema::kString),
           test::DataItem(1.0f, schema::kFloat32)},
          {test::DataItem(arolla::Bytes("1.0"), schema::kBytes),
           test::DataItem(1.0f, schema::kFloat32)},
          {test::DataItem(1, schema::kObject),
           test::DataItem(1.0f, schema::kFloat32)},
      };
      AssertLowerBoundDTypesAreTested(schema::kFloat32, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, Float32Negative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kFloat32)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(internal::AllocateExplicitSchema()),
      internal::DataItem(schema::kFloat32)));
}

TEST(Casting, Float32Errors) {
  EXPECT_THAT(
      ToFloat32(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                              schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to FLOAT32 is not supported"));
  EXPECT_THAT(
      ToFloat32(test::MixedDataSlice<int64_t, arolla::Unit>(
          {1, std::nullopt, std::nullopt},
          {std::nullopt, arolla::kUnit, std::nullopt})),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type MASK to FLOAT32 is not supported"));
  EXPECT_THAT(
      ToFloat32(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to FLOAT32 is not supported"));
  EXPECT_THAT(
      ToFloat32(test::DataItem(arolla::kUnit, schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type MASK to FLOAT32 is not supported"));
  EXPECT_THAT(ToFloat32(test::DataItem(arolla::Text("foo"), schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "unable to parse FLOAT32: 'foo'"));
}

TEST_P(CastingToFloat64Test, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto float64_slice, ToFloat64(input));
  EXPECT_THAT(float64_slice, IsEquivalentTo(output));
}

TEST_P(CastingToFloat64Test, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kFloat64)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToFloat64TestSuite, CastingToFloat64Test, ::testing::ValuesIn([] {
      auto float64_slice =
          test::DataSlice<double>({1.0, 2.0, std::nullopt}, schema::kFloat64);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kFloat64)},
          {test::DataSlice<int>({1, 2, std::nullopt}, schema::kInt32),
           float64_slice},
          {test::DataSlice<int64_t>({1, 2, std::nullopt}, schema::kInt64),
           float64_slice},
          {test::DataSlice<float>({1.0f, 2.0f, std::nullopt}, schema::kFloat32),
           float64_slice},
          {float64_slice, float64_slice},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kBool),
           test::DataSlice<double>({1.0, 0.0, std::nullopt}, schema::kFloat64)},
          {test::DataSlice<arolla::Text>({"1.0", "2", std::nullopt},
                                         schema::kString),
           float64_slice},
          {test::DataSlice<arolla::Bytes>({"1.0", "2", std::nullopt},
                                          schema::kBytes),
           float64_slice},
          {test::DataSlice<int64_t>({1, 2, std::nullopt}, schema::kObject),
           float64_slice},
          {test::MixedDataSlice<int, double>({1, std::nullopt, std::nullopt},
                                             {std::nullopt, 2.0, std::nullopt}),
           float64_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kFloat64)},
          {test::DataItem(1, schema::kInt32),
           test::DataItem(1.0, schema::kFloat64)},
          {test::DataItem(int64_t{1}, schema::kInt64),
           test::DataItem(1.0, schema::kFloat64)},
          {test::DataItem(1.0f, schema::kFloat32),
           test::DataItem(1.0, schema::kFloat64)},
          {test::DataItem(1.0, schema::kFloat64),
           test::DataItem(1.0, schema::kFloat64)},
          {test::DataItem(true, schema::kBool),
           test::DataItem(1.0, schema::kFloat64)},
          {test::DataItem(arolla::Text("1.0"), schema::kString),
           test::DataItem(1.0, schema::kFloat64)},
          {test::DataItem(arolla::Bytes("1.0"), schema::kBytes),
           test::DataItem(1.0, schema::kFloat64)},
          {test::DataItem(1, schema::kObject),
           test::DataItem(1.0, schema::kFloat64)},
      };
      AssertLowerBoundDTypesAreTested(schema::kFloat64, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, Float64Negative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kFloat64)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(internal::AllocateExplicitSchema()),
      internal::DataItem(schema::kFloat64)));
}

TEST(Casting, Float64Errors) {
  EXPECT_THAT(
      ToFloat64(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                              schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to FLOAT64 is not supported"));
  EXPECT_THAT(
      ToFloat64(test::MixedDataSlice<int64_t, arolla::Unit>(
          {1, std::nullopt, std::nullopt},
          {std::nullopt, arolla::kUnit, std::nullopt})),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type MASK to FLOAT64 is not supported"));
  EXPECT_THAT(
      ToFloat64(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to FLOAT64 is not supported"));
  EXPECT_THAT(
      ToFloat64(test::DataItem(arolla::kUnit, schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type MASK to FLOAT64 is not supported"));
  EXPECT_THAT(ToFloat64(test::DataItem(arolla::Text("foo"), schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "unable to parse FLOAT64: 'foo'"));
}

TEST_P(CastingToNoneTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto none_slice, ToNone(input));
  EXPECT_THAT(none_slice, IsEquivalentTo(output));
}

TEST_P(CastingToNoneTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kNone)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToNoneTestSuite, CastingToNoneTest, ::testing::ValuesIn([] {
      auto none_slice = test::EmptyDataSlice(3, schema::kNone);
      auto none_item = test::DataItem(std::nullopt, schema::kNone);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {none_slice, none_slice},
          {test::EmptyDataSlice(3, schema::kInt32), none_slice},
          {test::EmptyDataSlice(3, schema::kInt64), none_slice},
          {test::EmptyDataSlice(3, schema::kFloat32), none_slice},
          {test::EmptyDataSlice(3, schema::kFloat64), none_slice},
          {test::EmptyDataSlice(3, schema::kItemId), none_slice},
          {test::EmptyDataSlice(3, schema::kSchema), none_slice},
          {test::EmptyDataSlice(3, schema::kObject), none_slice},
          {test::EmptyDataSlice(3, schema::kMask), none_slice},
          {test::EmptyDataSlice(3, schema::kBool), none_slice},
          {test::EmptyDataSlice(3, schema::kBytes), none_slice},
          {test::EmptyDataSlice(3, schema::kString), none_slice},
          {test::EmptyDataSlice(3, schema::kExpr), none_slice},
          {test::EmptyDataSlice(3, internal::AllocateExplicitSchema()),
           none_slice},
          // DataItem cases.
          {none_item, none_item},
          {test::DataItem(std::nullopt, schema::kInt32), none_item},
          {test::DataItem(std::nullopt, schema::kInt64), none_item},
          {test::DataItem(std::nullopt, schema::kFloat32), none_item},
          {test::DataItem(std::nullopt, schema::kFloat64), none_item},
          {test::DataItem(std::nullopt, schema::kItemId), none_item},
          {test::DataItem(std::nullopt, schema::kSchema), none_item},
          {test::DataItem(std::nullopt, schema::kObject), none_item},
          {test::DataItem(std::nullopt, schema::kMask), none_item},
          {test::DataItem(std::nullopt, schema::kBool), none_item},
          {test::DataItem(std::nullopt, schema::kBytes), none_item},
          {test::DataItem(std::nullopt, schema::kString), none_item},
          {test::DataItem(std::nullopt, schema::kExpr), none_item},
          {test::DataItem(std::nullopt, internal::AllocateExplicitSchema()),
           none_item},
      };
      AssertLowerBoundDTypesAreTested(schema::kNone, test_cases);
      return test_cases;
    }()));

TEST(Casting, NoneErrors) {
  EXPECT_THAT(ToNone(test::DataSlice<arolla::Unit>(
                  {arolla::kUnit, std::nullopt}, schema::kMask)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "only empty slices can be converted to NONE"));
  EXPECT_THAT(ToNone(test::DataItem(arolla::kUnit, schema::kMask)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "only missing values can be converted to NONE"));
}

TEST_P(CastingToExprTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto expr_slice, ToExpr(input));
  EXPECT_THAT(expr_slice, IsEquivalentTo(output));
}

TEST_P(CastingToExprTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kExpr)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToExprTestSuite, CastingToExprTest, ::testing::ValuesIn([] {
      auto x = arolla::expr::ExprQuote(arolla::expr::Leaf("x"));
      auto expr_slice = test::DataSlice<arolla::expr::ExprQuote>(
          {x, std::nullopt}, schema::kExpr);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kExpr)},
          {expr_slice, expr_slice},
          {test::DataSlice<arolla::expr::ExprQuote>({x, std::nullopt},
                                                    schema::kObject),
           expr_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kExpr)},
          {test::DataItem(x, schema::kExpr), test::DataItem(x, schema::kExpr)},
          {test::DataItem(x, schema::kObject),
           test::DataItem(x, schema::kExpr)},
      };
      AssertLowerBoundDTypesAreTested(schema::kExpr, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, ExprNegative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kExpr)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kInt32), internal::DataItem(schema::kExpr)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kFloat32), internal::DataItem(schema::kExpr)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(internal::AllocateExplicitSchema()),
      internal::DataItem(schema::kExpr)));
}

TEST(Casting, ExprErrors) {
  auto x = arolla::expr::ExprQuote(arolla::expr::Leaf("x"));
  EXPECT_THAT(
      ToExpr(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                           schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to EXPR is not supported"));
  EXPECT_THAT(
      ToExpr(test::MixedDataSlice<arolla::expr::ExprQuote, arolla::Unit>(
          {x, std::nullopt, std::nullopt},
          {std::nullopt, arolla::kUnit, std::nullopt})),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type MASK to EXPR is not supported"));
  EXPECT_THAT(
      ToExpr(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to EXPR is not supported"));
  EXPECT_THAT(ToExpr(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to EXPR is not supported"));
}

TEST_P(CastingToStrTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto text_slice, ToStr(input));
  EXPECT_THAT(text_slice, IsEquivalentTo(output));
}

TEST_P(CastingToStrTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kString)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToStrTestSuite, CastingToStrTest, ::testing::ValuesIn([] {
      auto text_slice = test::DataSlice<arolla::Text>(
          {"fo\0o", "bar", std::nullopt}, schema::kString);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kString)},
          {text_slice, text_slice},
          {test::DataSlice<int>({1, 2, 3}, schema::kInt32),
           test::DataSlice<arolla::Text>({"1", "2", "3"}, schema::kString)},
          {test::DataSlice<int64_t>({1, 2, 3}, schema::kInt64),
           test::DataSlice<arolla::Text>({"1", "2", "3"}, schema::kString)},
          {test::DataSlice<float>({1.5f, 2.5f, 3.5f}, schema::kFloat32),
           test::DataSlice<arolla::Text>({"1.5", "2.5", "3.5"},
                                         schema::kString)},
          {test::DataSlice<double>({1.5, 2.5, 3.5}, schema::kFloat64),
           test::DataSlice<arolla::Text>({"1.5", "2.5", "3.5"},
                                         schema::kString)},
          {test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                         schema::kMask),
           test::DataSlice<arolla::Text>({"present", std::nullopt},
                                         schema::kString)},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kBool),
           test::DataSlice<arolla::Text>({"true", "false", std::nullopt},
                                         schema::kString)},
          {test::DataSlice<arolla::Bytes>({"fo\0o", "bar", std::nullopt},
                                          schema::kBytes),
           test::DataSlice<arolla::Text>({"b'fo'", "b'bar'", std::nullopt},
                                         schema::kString)},
          {test::DataSlice<arolla::Bytes>({"fo\0o", "bar", std::nullopt},
                                          schema::kObject),
           test::DataSlice<arolla::Text>({"b'fo'", "b'bar'", std::nullopt},
                                         schema::kString)},
          {test::MixedDataSlice<arolla::Text, arolla::Bytes>(
               {"fo\0o", std::nullopt, std::nullopt},
               {std::nullopt, "bar", std::nullopt}),
           test::DataSlice<arolla::Text>({"fo\0o", "b'bar'", std::nullopt},
                                         schema::kString)},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kString)},
          {test::DataItem("fo\0o", schema::kString),
           test::DataItem("fo\0o", schema::kString)},
          {test::DataItem(1, schema::kInt32),
           test::DataItem("1", schema::kString)},
          {test::DataItem(int64_t{1}, schema::kInt64),
           test::DataItem("1", schema::kString)},
          {test::DataItem(1.5f, schema::kFloat32),
           test::DataItem("1.5", schema::kString)},
          {test::DataItem(1.5, schema::kFloat64),
           test::DataItem("1.5", schema::kString)},
          {test::DataItem(arolla::kUnit, schema::kMask),
           test::DataItem("present", schema::kString)},
          {test::DataItem(true, schema::kBool),
           test::DataItem("true", schema::kString)},
          {test::DataItem("fo\0o", schema::kObject),
           test::DataItem("fo\0o", schema::kString)},
      };
      AssertLowerBoundDTypesAreTested(schema::kString, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, StrNegative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(internal::AllocateExplicitSchema()),
      internal::DataItem(schema::kString)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kItemId),
      internal::DataItem(schema::kString)));
}

TEST(Casting, TextErrors) {
  EXPECT_THAT(
      ToStr(test::DataSlice<internal::ObjectId>({std::nullopt, std::nullopt},
                                                schema::kItemId)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema ITEMID to STRING is not supported"));
  EXPECT_THAT(
      ToStr(test::MixedDataSlice<arolla::Text, internal::ObjectId>(
          {"foo", std::nullopt, std::nullopt},
          {std::nullopt, internal::AllocateSingleObject(), std::nullopt})),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type ITEMID to STRING is not supported"));
  EXPECT_THAT(
      ToStr(test::DataItem(std::nullopt, schema::kItemId)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema ITEMID to STRING is not supported"));
  EXPECT_THAT(
      ToStr(test::DataItem(internal::AllocateSingleObject(), schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type ITEMID to STRING is not supported"));
}

TEST_P(CastingToBytesTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto text_slice, ToBytes(input));
  EXPECT_THAT(text_slice, IsEquivalentTo(output));
}

TEST_P(CastingToBytesTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kBytes)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToBytesTestSuite, CastingToBytesTest, ::testing::ValuesIn([] {
      auto bytes_slice = test::DataSlice<arolla::Bytes>(
          {"fo\0o", "bar", std::nullopt}, schema::kBytes);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kBytes)},
          {bytes_slice, bytes_slice},
          {test::DataSlice<arolla::Bytes>({"fo\0o", "bar", std::nullopt},
                                          schema::kObject),
           bytes_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kBytes)},
          {test::DataItem(arolla::Bytes("fo\0o"), schema::kBytes),
           test::DataItem(arolla::Bytes("fo\0o"), schema::kBytes)},
          {test::DataItem(arolla::Bytes("fo\0o"), schema::kObject),
           test::DataItem(arolla::Bytes("fo\0o"), schema::kBytes)},
      };
      AssertLowerBoundDTypesAreTested(schema::kBytes, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, BytesNegative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(internal::AllocateExplicitSchema()),
      internal::DataItem(schema::kBytes)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kItemId), internal::DataItem(schema::kBytes)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kInt32), internal::DataItem(schema::kBytes)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kFloat32),
      internal::DataItem(schema::kBytes)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kBytes)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kString), internal::DataItem(schema::kBytes)));
}

TEST(Casting, BytesErrors) {
  EXPECT_THAT(
      ToBytes(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                            schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to BYTES is not supported"));
  EXPECT_THAT(ToBytes(test::MixedDataSlice<arolla::Bytes, arolla::Unit>(
                  {"foo", std::nullopt, std::nullopt},
                  {std::nullopt, arolla::kUnit, std::nullopt})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to BYTES is not supported"));
  EXPECT_THAT(
      ToBytes(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to BYTES is not supported"));
  EXPECT_THAT(ToBytes(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to BYTES is not supported"));
}

TEST_P(CastingDecodeTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto text_slice, Decode(input, "strict"));
  EXPECT_THAT(text_slice, IsEquivalentTo(output));
}

INSTANTIATE_TEST_SUITE_P(
    CastingDecodeTestSuite, CastingDecodeTest, ::testing::ValuesIn([] {
      auto text_slice = test::DataSlice<arolla::Text>(
          {"fo\0o", "bar", std::nullopt}, schema::kString);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kString)},
          {text_slice, text_slice},
          {test::DataSlice<arolla::Bytes>({"fo\0o", "bar", std::nullopt},
                                          schema::kBytes),
           text_slice},
          {test::DataSlice<arolla::Bytes>({"fo\0o", "bar", std::nullopt},
                                          schema::kObject),
           text_slice},
          {test::MixedDataSlice<arolla::Text, arolla::Bytes>(
               {"fo\0o", std::nullopt, std::nullopt},
               {std::nullopt, "bar", std::nullopt}),
           text_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kString)},
          {test::DataItem("fo\0o", schema::kString),
           test::DataItem("fo\0o", schema::kString)},
          {test::DataItem("fo\0o", schema::kObject),
           test::DataItem("fo\0o", schema::kString)},
      };
      AssertLowerBoundDTypesAreTested(schema::kString, test_cases);
      return test_cases;
    }()));

TEST(Casting, DecodeErrors) {
  EXPECT_THAT(
      Decode(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                           schema::kMask),
             "strict"),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to STRING is not supported"));
  EXPECT_THAT(Decode(test::MixedDataSlice<arolla::Text, arolla::Unit>(
                  {"foo", std::nullopt, std::nullopt},
                  {std::nullopt, arolla::kUnit, std::nullopt}),
                  "strict"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to STRING is not supported"));
  EXPECT_THAT(Decode(test::MixedDataSlice<arolla::Text, arolla::Bytes>(
                  {"foo", std::nullopt, std::nullopt},
                  {std::nullopt, "te\xC0\0xt", std::nullopt}),
                  "strict"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "invalid UTF-8 sequence at position 2"));
  EXPECT_THAT(
      Decode(test::DataItem(arolla::kUnit, schema::kMask), "strict"),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to STRING is not supported"));
  EXPECT_THAT(Decode(test::DataItem(arolla::kUnit, schema::kObject), "strict"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to STRING is not supported"));
  EXPECT_THAT(
      Decode(test::DataItem(arolla::Bytes("te\xC0\0xt"), schema::kBytes),
             "strict"),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "invalid UTF-8 sequence at position 2"));

  EXPECT_THAT(
      Decode(test::DataItem(arolla::Bytes("te\xC0\0xt"), schema::kBytes),
             "ignore"),
      IsOkAndHolds(
          IsEquivalentTo(test::DataItem("te", schema::kString))));
  EXPECT_THAT(
      Decode(test::DataItem(arolla::Bytes("te\xC0\0xt"), schema::kBytes),
             "replace"),
      IsOkAndHolds(
          IsEquivalentTo(test::DataItem("te\uFFFD", schema::kString))));
}

TEST_P(CastingEncodeTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto bytes_slice, Encode(input));
  EXPECT_THAT(bytes_slice, IsEquivalentTo(output));
}

INSTANTIATE_TEST_SUITE_P(
    CastingEncodeTestSuite, CastingEncodeTest, ::testing::ValuesIn([] {
      auto bytes_slice = test::DataSlice<arolla::Bytes>(
          {"fo\0o", "bar", std::nullopt}, schema::kBytes);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kBytes)},
          {bytes_slice, bytes_slice},
          {test::DataSlice<arolla::Text>({"fo\0o", "bar", std::nullopt},
                                         schema::kString),
           bytes_slice},
          {test::DataSlice<arolla::Text>({"fo\0o", "bar", std::nullopt},
                                         schema::kObject),
           bytes_slice},
          {test::MixedDataSlice<arolla::Bytes, arolla::Text>(
               {"fo\0o", std::nullopt, std::nullopt},
               {std::nullopt, "bar", std::nullopt}),
           bytes_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kBytes)},
          {test::DataItem(arolla::Bytes("fo\0o"), schema::kBytes),
           test::DataItem(arolla::Bytes("fo\0o"), schema::kBytes)},
          {test::DataItem(arolla::Bytes("fo\0o"), schema::kObject),
           test::DataItem(arolla::Bytes("fo\0o"), schema::kBytes)},
      };
      AssertLowerBoundDTypesAreTested(schema::kBytes, test_cases);
      return test_cases;
    }()));

TEST(Casting, EncodeErrors) {
  EXPECT_THAT(
      Encode(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                           schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to BYTES is not supported"));
  EXPECT_THAT(Encode(test::MixedDataSlice<arolla::Text, arolla::Unit>(
                  {"foo", std::nullopt, std::nullopt},
                  {std::nullopt, arolla::kUnit, std::nullopt})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to BYTES is not supported"));
  EXPECT_THAT(
      Encode(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to BYTES is not supported"));
  EXPECT_THAT(Encode(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to BYTES is not supported"));
}

TEST_P(CastingToMaskTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto mask_slice, ToMask(input));
  EXPECT_THAT(mask_slice, IsEquivalentTo(output));
}

TEST_P(CastingToMaskTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kMask)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToMaskTestSuite, CastingToMaskTest, ::testing::ValuesIn([] {
      auto mask_slice = test::DataSlice<arolla::Unit>(
          {arolla::kUnit, std::nullopt}, schema::kMask);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kMask)},
          {mask_slice, mask_slice},
          {test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                         schema::kObject),
           mask_slice},
          // BOOLEAN -> MASK: True -> present, False -> missing.
          {test::DataSlice<bool>({true, std::nullopt}, schema::kBool),
           mask_slice},
          {test::DataSlice<bool>({false, std::nullopt}, schema::kBool),
           test::EmptyDataSlice(2, schema::kMask)},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kBool),
           test::DataSlice<arolla::Unit>(
               {arolla::kUnit, std::nullopt, std::nullopt}, schema::kMask)},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kObject),
           test::DataSlice<arolla::Unit>(
               {arolla::kUnit, std::nullopt, std::nullopt}, schema::kMask)},
          {test::MixedDataSlice<bool, arolla::Unit>(
               {true, std::nullopt, std::nullopt},
               {std::nullopt, arolla::kUnit, std::nullopt}),
           test::DataSlice<arolla::Unit>(
               {arolla::kUnit, arolla::kUnit, std::nullopt}, schema::kMask)},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kMask)},
          {test::DataItem(arolla::kUnit, schema::kMask),
           test::DataItem(arolla::kUnit, schema::kMask)},
          {test::DataItem(arolla::kUnit, schema::kObject),
           test::DataItem(arolla::kUnit, schema::kMask)},
          // BOOLEAN -> MASK DataItem cases.
          {test::DataItem(true, schema::kBool),
           test::DataItem(arolla::kUnit, schema::kMask)},
          {test::DataItem(false, schema::kBool),
           test::DataItem(std::nullopt, schema::kMask)},
          {test::DataItem(true, schema::kObject),
           test::DataItem(arolla::kUnit, schema::kMask)},
          {test::DataItem(false, schema::kObject),
           test::DataItem(std::nullopt, schema::kMask)},
      };
      AssertLowerBoundDTypesAreTested(schema::kMask, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, MaskNegative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kInt32), internal::DataItem(schema::kMask)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kFloat32), internal::DataItem(schema::kMask)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kString), internal::DataItem(schema::kMask)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBytes), internal::DataItem(schema::kMask)));
}

TEST(Casting, MaskErrors) {
  EXPECT_THAT(
      ToMask(test::DataSlice<int>({1, std::nullopt}, schema::kInt32)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema INT32 to MASK is not supported"));
  EXPECT_THAT(ToMask(test::MixedDataSlice<int64_t, arolla::Unit>(
                  {1, std::nullopt, std::nullopt},
                  {std::nullopt, arolla::kUnit, std::nullopt})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type INT64 to MASK is not supported"));
  EXPECT_THAT(
      ToMask(test::DataItem(1, schema::kInt32)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema INT32 to MASK is not supported"));
  EXPECT_THAT(ToMask(test::DataItem(1, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type INT32 to MASK is not supported"));
}

TEST_P(CastingToBoolTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto bool_slice, ToBool(input));
  EXPECT_THAT(bool_slice, IsEquivalentTo(output));
}

TEST_P(CastingToBoolTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kBool)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToBoolTestSuite, CastingToBoolTest, ::testing::ValuesIn([] {
      auto bool_slice =
          test::DataSlice<bool>({true, false, std::nullopt}, schema::kBool);
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kBool)},
          {bool_slice, bool_slice},
          {test::DataSlice<int>({1, 0, std::nullopt}, schema::kInt32),
           bool_slice},
          {test::DataSlice<int64_t>({int64_t{1}, int64_t{0}, std::nullopt},
                                    schema::kInt64),
           bool_slice},
          {test::DataSlice<float>({1.0f, 0.0f, std::nullopt}, schema::kFloat32),
           bool_slice},
          {test::DataSlice<double>({1.0, 0.0, std::nullopt}, schema::kFloat64),
           bool_slice},
          {test::DataSlice<bool>({true, false, std::nullopt}, schema::kObject),
           bool_slice},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kBool)},
          {test::DataItem(true, schema::kBool),
           test::DataItem(true, schema::kBool)},
          {test::DataItem(1, schema::kInt32),
           test::DataItem(true, schema::kBool)},
          {test::DataItem(int64_t{1}, schema::kInt64),
           test::DataItem(true, schema::kBool)},
          {test::DataItem(1.0f, schema::kFloat32),
           test::DataItem(true, schema::kBool)},
          {test::DataItem(1.0, schema::kFloat64),
           test::DataItem(true, schema::kBool)},
          {test::DataItem(true, schema::kObject),
           test::DataItem(true, schema::kBool)},
      };
      AssertLowerBoundDTypesAreTested(schema::kBool, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, BoolNegative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kString), internal::DataItem(schema::kBool)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kBool)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBytes), internal::DataItem(schema::kBool)));
}

TEST(Casting, BoolErrors) {
  EXPECT_THAT(ToBool(test::DataSlice<arolla::Text>({"foo", std::nullopt},
                                                   schema::kString)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting a DataSlice with schema STRING to BOOLEAN is "
                       "not supported"));
  EXPECT_THAT(ToBool(test::DataSlice<arolla::Unit>(
                  {arolla::kUnit, std::nullopt}, schema::kMask)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting a DataSlice with schema MASK to BOOLEAN is not "
                       "supported; try `kd.cond(slice, True, False)` instead"));
  EXPECT_THAT(
      ToBool(test::MixedDataSlice<arolla::Text, bool>(
          {"foo", std::nullopt, std::nullopt},
          {std::nullopt, true, std::nullopt})),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type STRING to BOOLEAN is not supported"));
  EXPECT_THAT(ToBool(test::MixedDataSlice<arolla::Unit, bool>(
                  {arolla::kUnit, std::nullopt, std::nullopt},
                  {std::nullopt, true, std::nullopt})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to BOOLEAN is not supported; "
                       "try `kd.cond(slice, "
                       "True, False)` instead"));
  EXPECT_THAT(ToBool(test::DataItem(arolla::Text("foo"), schema::kString)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting a DataSlice with schema STRING to BOOLEAN is "
                       "not supported"));
  EXPECT_THAT(
      ToBool(test::DataItem(arolla::Text("foo"), schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type STRING to BOOLEAN is not supported"));
  EXPECT_THAT(ToBool(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to BOOLEAN is not supported; "
                       "try `kd.cond(slice, "
                       "True, False)` instead"));
}

TEST_P(CastingToItemIdTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto item_id_slice, ToItemId(input));
  EXPECT_THAT(item_id_slice, IsEquivalentTo(output));
}

TEST_P(CastingToItemIdTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kItemId)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToItemIdTestSuite, CastingToItemIdTest, ::testing::ValuesIn([] {
      auto empty_objects = internal::DataSliceImpl::AllocateEmptyObjects(3);
      auto item_id_slice = *DataSlice::Create(
          empty_objects, DataSlice::JaggedShape::FlatFromSize(3),
          internal::DataItem(schema::kItemId));
      auto explicit_schema = internal::AllocateExplicitSchema();
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kItemId)},
          {*DataSlice::Create(empty_objects,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              internal::DataItem(schema::kItemId)),
           item_id_slice},
          {*DataSlice::Create(empty_objects,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              internal::DataItem(schema::kObject)),
           item_id_slice},
          {*DataSlice::Create(
               empty_objects, DataSlice::JaggedShape::FlatFromSize(3),
               internal::DataItem(internal::AllocateExplicitSchema())),
           item_id_slice},
          {test::DataSlice<internal::ObjectId>(
               {explicit_schema, std::nullopt, explicit_schema},
               schema::kSchema),
           test::DataSlice<internal::ObjectId>(
               {explicit_schema, std::nullopt, explicit_schema},
               schema::kItemId)},
          {*DataSlice::Create(empty_objects,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              internal::DataItem(explicit_schema)),
           *DataSlice::Create(empty_objects,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              internal::DataItem(schema::kItemId))},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kItemId)},
          {test::DataItem(empty_objects[0], schema::kItemId),
           test::DataItem(empty_objects[0], schema::kItemId)},
          {test::DataItem(empty_objects[0], schema::kObject),
           test::DataItem(empty_objects[0], schema::kItemId)},
          {test::DataItem(empty_objects[0], internal::AllocateExplicitSchema()),
           test::DataItem(empty_objects[0], schema::kItemId)},
          {test::Schema(explicit_schema),
           test::DataItem(explicit_schema, schema::kItemId)},
      };
      AssertLowerBoundDTypesAreTested(schema::kItemId, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, ItemIdNegative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBool), internal::DataItem(schema::kItemId)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kItemId)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kInt32), internal::DataItem(schema::kItemId)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kFloat32),
      internal::DataItem(schema::kItemId)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kString),
      internal::DataItem(schema::kItemId)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBytes), internal::DataItem(schema::kItemId)));
}

TEST(Casting, ItemIdErrors) {
  EXPECT_THAT(
      ToItemId(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                             schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to ITEMID is not supported"));
  EXPECT_THAT(
      ToItemId(test::MixedDataSlice<internal::ObjectId, arolla::Unit>(
          {internal::AllocateSingleObject(), std::nullopt, std::nullopt},
          {std::nullopt, arolla::kUnit, std::nullopt})),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type MASK to ITEMID is not supported"));
  EXPECT_THAT(
      ToItemId(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to ITEMID is not supported"));
  EXPECT_THAT(ToItemId(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to ITEMID is not supported"));
  EXPECT_THAT(
      ToItemId(test::Schema(schema::kInt32)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "casting data of type DTYPE to ITEMID is not supported"));
}

TEST_P(CastingToSchemaTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto schema_slice, ToSchema(input));
  EXPECT_THAT(schema_slice, IsEquivalentTo(output));
}

TEST_P(CastingToSchemaTest, CanCastTo) {
  const auto& input = GetParam().input;
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kSchema)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToSchemaTestSuite, CastingToSchemaTest, ::testing::ValuesIn([] {
      auto schema_obj = internal::AllocateExplicitSchema();
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kSchema)},
          {test::DataSlice<schema::DType>({schema::kInt32, std::nullopt},
                                          schema::kSchema),
           test::DataSlice<schema::DType>({schema::kInt32, std::nullopt},
                                          schema::kSchema)},
          {test::DataSlice<internal::ObjectId>({schema_obj, std::nullopt},
                                               schema::kSchema),
           test::DataSlice<internal::ObjectId>({schema_obj, std::nullopt},
                                               schema::kSchema)},
          {test::MixedDataSlice<schema::DType, internal::ObjectId>(
               {schema::kInt32, std::nullopt}, {std::nullopt, schema_obj},
               schema::kSchema),
           test::MixedDataSlice<schema::DType, internal::ObjectId>(
               {schema::kInt32, std::nullopt}, {std::nullopt, schema_obj},
               schema::kSchema)},
          {test::DataSlice<schema::DType>({schema::kInt32, std::nullopt},
                                          schema::kObject),
           test::DataSlice<schema::DType>({schema::kInt32, std::nullopt},
                                          schema::kSchema)},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kSchema)},
          {test::DataItem(schema::kInt32, schema::kSchema),
           test::DataItem(schema::kInt32, schema::kSchema)},
          {test::DataItem(schema_obj, schema::kSchema),
           test::DataItem(schema_obj, schema::kSchema)},
          {test::DataItem(schema::kInt32, schema::kObject),
           test::DataItem(schema::kInt32, schema::kSchema)},
      };
      AssertLowerBoundDTypesAreTested(schema::kSchema, test_cases);
      return test_cases;
    }()));

TEST(CanCastTo, SchemaNegative) {
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBool), internal::DataItem(schema::kSchema)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), internal::DataItem(schema::kSchema)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kInt32), internal::DataItem(schema::kSchema)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kFloat32),
      internal::DataItem(schema::kSchema)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kString),
      internal::DataItem(schema::kSchema)));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBytes), internal::DataItem(schema::kSchema)));
}

TEST(Casting, SchemaErrors) {
  auto obj_id = internal::AllocateSingleObject();
  EXPECT_THAT(
      ToSchema(test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                             schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to SCHEMA is not supported"));
  EXPECT_THAT(ToSchema(test::MixedDataSlice<schema::DType, arolla::Unit>(
                  {schema::kInt32, std::nullopt, std::nullopt},
                  {std::nullopt, arolla::kUnit, std::nullopt})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to SCHEMA is not supported"));
  EXPECT_THAT(
      ToSchema(test::DataSlice<internal::ObjectId>({obj_id, std::nullopt},
                                                   schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               absl::StrFormat("casting item %v to SCHEMA is not supported",
                               obj_id)));
  EXPECT_THAT(
      ToSchema(test::DataItem(arolla::kUnit, schema::kMask)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "casting a DataSlice with schema MASK to SCHEMA is not supported"));
  EXPECT_THAT(ToSchema(test::DataItem(arolla::kUnit, schema::kObject)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "casting data of type MASK to SCHEMA is not supported"));
  EXPECT_THAT(
      ToSchema(test::DataItem(obj_id, schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               absl::StrFormat("casting item %v to SCHEMA is not supported",
                               obj_id)));
}

TEST_P(CastingToEntityTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  const auto& entity_schema = output.GetSchemaImpl();
  ASSERT_TRUE(entity_schema.is_struct_schema());
  ASSERT_OK_AND_ASSIGN(auto item_id_slice, ToEntity(input, entity_schema));
  EXPECT_THAT(item_id_slice, testing::IsDeepEquivalentTo(output));
}

TEST_P(CastingToEntityTest, CanCastTo) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  const auto& entity_schema = output.GetSchemaImpl();
  ASSERT_TRUE(entity_schema.is_struct_schema());
  EXPECT_TRUE(casting_internal::IsProbablyCastableTo(input.GetSchemaImpl(),
                                                     entity_schema));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToEntityTestSuite, CastingToEntityTest, ::testing::ValuesIn([] {
      auto obj = internal::AllocateSingleObject();
      auto entity_schema_1 = internal::AllocateExplicitSchema();

      // Write another schema to the db.
      auto entity_schema_3 = internal::AllocateExplicitSchema();
      auto db = DataBag::EmptyMutable();
      EXPECT_OK(db->GetMutableImpl()->SetAttr(
          internal::DataItem(obj), schema::kSchemaAttr,
          internal::DataItem(entity_schema_3)));

      // NOTE: The input is casted to the output's entity_schema.
      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, entity_schema_1)},
          {test::EmptyDataSlice(3, schema::kObject),
           test::EmptyDataSlice(3, entity_schema_1)},
          {test::DataSlice<ObjectId>({obj}, entity_schema_1),
           test::DataSlice<ObjectId>({obj}, entity_schema_1)},
          {test::DataSlice<ObjectId>({obj}, entity_schema_1, db),
           test::DataSlice<ObjectId>({obj}, entity_schema_1, db)},
          {test::DataSlice<ObjectId>({obj}, schema::kObject, db),
           test::DataSlice<ObjectId>({obj}, entity_schema_3, db)},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, entity_schema_1)},
          {test::DataItem(std::nullopt, schema::kObject),
           test::DataItem(std::nullopt, entity_schema_1)},
          {test::DataItem(obj, entity_schema_1),
           test::DataItem(obj, entity_schema_1)},
          {test::DataItem(obj, entity_schema_1, db),
           test::DataItem(obj, entity_schema_1, db)},
          {test::DataItem(obj, schema::kObject, db),
           test::DataItem(obj, entity_schema_3, db)},
      };
      return test_cases;
    }()));

TEST(CanCastTo, EntityNegative) {
  auto entity_schema = internal::DataItem(internal::AllocateExplicitSchema());
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kInt32), entity_schema));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kFloat32), entity_schema));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBool), entity_schema));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kMask), entity_schema));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kString), entity_schema));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kBytes), entity_schema));
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      internal::DataItem(schema::kSchema), entity_schema));
}

TEST(Casting, EntityErrors) {
  auto obj = internal::AllocateSingleObject();
  auto entity_schema = internal::AllocateExplicitSchema();
  auto entity_schema_2 = internal::AllocateExplicitSchema();
  auto db = DataBag::EmptyMutable();
  EXPECT_OK(db->GetMutableImpl()->SetAttr(internal::DataItem(obj),
                                          schema::kSchemaAttr,
                                          internal::DataItem(entity_schema)));
  auto db2 = DataBag::EmptyMutable();
  EXPECT_OK(db2->GetMutableImpl()->SetAttr(
      internal::DataItem(obj), schema::kSchemaAttr,
      internal::DataItem(entity_schema_2)));

  EXPECT_THAT(ToEntity(test::EmptyDataSlice(3, schema::kNone),
                       internal::DataItem(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "expected an entity schema, got: INT32"));
  EXPECT_THAT(
      ToEntity(test::EmptyDataSlice(3, schema::kNone), internal::DataItem(1)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "expected an entity schema, got: 1"));
  // If the bag is missing, the error is about the missing bag.
  EXPECT_THAT(ToEntity(test::DataSlice<arolla::Unit>(
                           {arolla::kUnit, std::nullopt}, schema::kMask),
                       internal::DataItem(entity_schema)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr(absl::StrFormat(
                           "(deep) casting from MASK to entity schema %v is "
                           "currently not supported",
                           internal::DataItem(entity_schema)))));

  // If the slice is empty and there is no bag, the error correctly reports
  // schema mismatch without needing the bag.
  EXPECT_THAT(ToEntity(test::EmptyDataSlice(3, schema::kMask, /*db=*/nullptr),
                       internal::DataItem(entity_schema)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr(absl::StrFormat(
                           "(deep) casting from MASK to entity schema %v is "
                           "currently not supported",
                           internal::DataItem(entity_schema)))));

  // Empty OBJECT slice without bag can be cast successfully.
  ASSERT_OK_AND_ASSIGN(
      auto empty_obj_no_bag,
      ToEntity(test::EmptyDataSlice(3, schema::kObject, /*db=*/nullptr),
               internal::DataItem(entity_schema)));
  EXPECT_TRUE(empty_obj_no_bag.IsEmpty());
  EXPECT_EQ(empty_obj_no_bag.GetSchemaImpl(),
            internal::DataItem(entity_schema));
  EXPECT_EQ(empty_obj_no_bag.GetBag(), nullptr);

  // If the "wrong" bag is attached, the error is still fine (it will be the
  // empty schema).
  EXPECT_THAT(ToEntity(test::DataSlice<arolla::Unit>(
                           {arolla::kUnit, std::nullopt}, schema::kMask, db2),
                       internal::DataItem(entity_schema)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr(absl::StrFormat(
                           "(deep) casting from MASK to entity schema "
                           "ENTITY() with id %v is currently not supported",
                           internal::DataItem(entity_schema)))));
  // When the bag is attached, the error is the same.
  EXPECT_THAT(ToEntity(test::DataSlice<arolla::Unit>(
                           {arolla::kUnit, std::nullopt}, schema::kMask, db),
                       internal::DataItem(entity_schema)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr(absl::StrFormat(
                           "(deep) casting from MASK to entity schema ENTITY() "
                           "with id %v is currently not supported",
                           internal::DataItem(entity_schema)))));
  EXPECT_THAT(
      ToEntity(test::DataSlice<ObjectId>({obj, std::nullopt}, entity_schema),
               internal::DataItem(entity_schema_2)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr(absl::StrFormat(
                   "(deep) casting from entity schema %v to entity schema %v "
                   "without DataBag is currently not supported",
                   internal::DataItem(entity_schema),
                   internal::DataItem(entity_schema_2)))));
  // OBJECT -> Entity errors.
  // No bag.
  EXPECT_THAT(ToEntity(test::DataItem(internal::AllocateSingleObject(),
                                      internal::DataItem(schema::kObject)),
                       internal::DataItem(entity_schema)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       ContainsRegex("must have a DataBag.*when validating "
                                     "equivalence of existing __schema__")));
  // Missing __schema__.
  EXPECT_THAT(
      ToEntity(test::DataItem(internal::AllocateSingleObject(),
                              internal::DataItem(schema::kObject),
                              DataBag::EmptyMutable()),
               internal::DataItem(entity_schema)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               ContainsRegex("object.*is missing __schema__ attribute.*when "
                             "validating equivalence of existing __schema__")));
  // No common schema.
  EXPECT_THAT(
      ToEntity(test::MixedDataSlice<int, internal::ObjectId>(
                   {1, std::nullopt}, {std::nullopt, obj}, schema::kObject, db),
               internal::DataItem(entity_schema)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("cannot find a common schema")));
  // Not implicitly castable.
  EXPECT_THAT(
      ToEntity(
          test::MixedDataSlice<int, float>(
              {1, std::nullopt}, {std::nullopt, 2.0f}, schema::kObject, db),
          internal::DataItem(entity_schema)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr(absl::StrFormat(
                   "DataSlice with an Entity schema must hold Entities or "
                   "Objects.; when (deep) casting slice DataSlice([1, 2.0], "
                   "schema: OBJECT, shape: JaggedShape(2)) to "
                   "entity schema ENTITY() with id %v",
                   internal::DataItem(entity_schema)))));
}

TEST_P(CastingToObjectTest, Casting) {
  const auto& input = GetParam().input;
  const auto& output = GetParam().output;
  ASSERT_OK_AND_ASSIGN(auto obj_slice, ToObject(input));
  EXPECT_THAT(obj_slice, IsEquivalentTo(output));
}

TEST_P(CastingToObjectTest, CanCastToNegative) {
  const auto& input = GetParam().input;
  EXPECT_FALSE(casting_internal::IsProbablyCastableTo(
      input.GetSchemaImpl(), internal::DataItem(schema::kObject)));
}

INSTANTIATE_TEST_SUITE_P(
    CastingToObjectTestSuite, CastingToObjectTest, ::testing::ValuesIn([] {
      auto object_slice = internal::DataSliceImpl::AllocateEmptyObjects(3);
      auto schema_slice = internal::DataSliceImpl::Create(
          3, internal::DataItem(internal::AllocateExplicitSchema()));
      auto db = DataBag::EmptyMutable();
      EXPECT_OK(db->GetMutableImpl()->SetAttr(object_slice, schema::kSchemaAttr,
                                              schema_slice));

      std::vector<CastingTestCase> test_cases = {
          // DataSliceImpl cases.
          {test::EmptyDataSlice(3, schema::kNone),
           test::EmptyDataSlice(3, schema::kObject)},
          {test::DataSlice<int>({1, std::nullopt}, schema::kInt32),
           test::DataSlice<int>({1, std::nullopt}, schema::kObject)},
          {test::DataSlice<int64_t>({1, std::nullopt}, schema::kInt64),
           test::DataSlice<int64_t>({1, std::nullopt}, schema::kObject)},
          {test::DataSlice<float>({1.0f, std::nullopt}, schema::kFloat32),
           test::DataSlice<float>({1.0f, std::nullopt}, schema::kObject)},
          {test::DataSlice<double>({1.0, std::nullopt}, schema::kFloat64),
           test::DataSlice<double>({1.0, std::nullopt}, schema::kObject)},
          {test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                         schema::kMask),
           test::DataSlice<arolla::Unit>({arolla::kUnit, std::nullopt},
                                         schema::kObject)},
          {test::DataSlice<bool>({true, std::nullopt}, schema::kBool),
           test::DataSlice<bool>({true, std::nullopt}, schema::kObject)},
          {test::DataSlice<arolla::Bytes>({"foo", std::nullopt},
                                          schema::kBytes),
           test::DataSlice<arolla::Bytes>({"foo", std::nullopt},
                                          schema::kObject)},
          {test::DataSlice<arolla::Text>({"foo", std::nullopt},
                                         schema::kString),
           test::DataSlice<arolla::Text>({"foo", std::nullopt},
                                         schema::kObject)},
          {test::DataSlice<arolla::expr::ExprQuote>(
               {arolla::expr::ExprQuote(arolla::expr::Leaf("x")), std::nullopt},
               schema::kExpr),
           test::DataSlice<arolla::expr::ExprQuote>(
               {arolla::expr::ExprQuote(arolla::expr::Leaf("x")), std::nullopt},
               schema::kObject)},
          {test::DataSlice<schema::DType>({schema::kInt32, std::nullopt},
                                          schema::kSchema),
           test::DataSlice<schema::DType>({schema::kInt32, std::nullopt},
                                          schema::kObject)},
          {*DataSlice::Create(object_slice,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              internal::DataItem(schema::kItemId), db),
           *DataSlice::Create(object_slice,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              internal::DataItem(schema::kObject), db)},
          {test::MixedDataSlice<int, arolla::Text>(
               {1, std::nullopt, std::nullopt},
               {std::nullopt, "bar", std::nullopt}),
           test::MixedDataSlice<int, arolla::Text>(
               {1, std::nullopt, std::nullopt},
               {std::nullopt, "bar", std::nullopt}, schema::kObject)},
          {*DataSlice::Create(object_slice,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              schema_slice[0], db),
           *DataSlice::Create(object_slice,
                              DataSlice::JaggedShape::FlatFromSize(3),
                              internal::DataItem(schema::kObject), db)},
          // DataItem cases.
          {test::DataItem(std::nullopt, schema::kNone),
           test::DataItem(std::nullopt, schema::kObject)},
          {test::DataItem(1, schema::kInt32),
           test::DataItem(1, schema::kObject)},
          {test::DataItem(int64_t{1}, schema::kInt64),
           test::DataItem(int64_t{1}, schema::kObject)},
          {test::DataItem(1.0f, schema::kFloat32),
           test::DataItem(1.0f, schema::kObject)},
          {test::DataItem(1.0, schema::kFloat64),
           test::DataItem(1.0, schema::kObject)},
          {test::DataItem(arolla::kUnit, schema::kMask),
           test::DataItem(arolla::kUnit, schema::kObject)},
          {test::DataItem(true, schema::kBool),
           test::DataItem(true, schema::kObject)},
          {test::DataItem(arolla::Bytes("foo"), schema::kBytes),
           test::DataItem(arolla::Bytes("foo"), schema::kObject)},
          {test::DataItem(arolla::Text("foo"), schema::kString),
           test::DataItem(arolla::Text("foo"), schema::kObject)},
          {test::DataItem(arolla::expr::ExprQuote(arolla::expr::Leaf("x")),
                          schema::kExpr),
           test::DataItem(arolla::expr::ExprQuote(arolla::expr::Leaf("x")),
                          schema::kObject)},
          {test::DataItem(schema::kInt32, schema::kSchema),
           test::DataItem(schema::kInt32, schema::kObject)},
          {test::DataItem(object_slice[0], schema::kItemId, db),
           test::DataItem(object_slice[0], schema::kObject, db)},
          {test::DataItem(1, schema::kObject),
           test::DataItem(1, schema::kObject)},
          {test::DataItem(object_slice[0], schema_slice[0], db),
           test::DataItem(object_slice[0], schema::kObject, db)},
      };
      AssertLowerBoundDTypesAreTested(schema::kObject, test_cases);
      return test_cases;
    }()));

TEST(Casting, ToObjectEmbedding) {
  auto object_slice = internal::DataSliceImpl::AllocateEmptyObjects(3);
  auto schema_slice = internal::DataSliceImpl::Create(
      3, internal::DataItem(internal::AllocateExplicitSchema()));
  {
    // Slice.
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto slice,
        DataSlice::Create(object_slice, DataSlice::JaggedShape::FlatFromSize(3),
                          schema_slice[0], db));
    EXPECT_THAT(ToObject(slice),
                IsOkAndHolds(IsEquivalentTo(*DataSlice::Create(
                    object_slice, DataSlice::JaggedShape::FlatFromSize(3),
                    internal::DataItem(schema::kObject), db))));

    auto expected_db = DataBag::EmptyMutable();
    auto& expected_db_impl = *expected_db->GetMutableImpl();
    ASSERT_OK(expected_db_impl.SetAttr(object_slice, schema::kSchemaAttr,
                                       schema_slice));
    EXPECT_THAT(db->GetImpl(), DataBagEqual(expected_db_impl));
  }
  {
    // Item.
    auto db = DataBag::EmptyMutable();
    auto item = test::DataItem(object_slice[0], schema_slice[0], db);
    EXPECT_THAT(ToObject(item), IsOkAndHolds(IsEquivalentTo(test::DataItem(
                                    object_slice[0], schema::kObject, db))));
    auto expected_db = DataBag::EmptyMutable();
    auto& expected_db_impl = *expected_db->GetMutableImpl();
    ASSERT_OK(expected_db_impl.SetAttr(object_slice[0], schema::kSchemaAttr,
                                       schema_slice[0]));
    EXPECT_THAT(db->GetImpl(), DataBagEqual(expected_db_impl));
  }
  {
    // No schema validation (overwrite).
    auto db = DataBag::EmptyMutable();
    auto& db_impl = *db->GetMutableImpl();
    ASSERT_OK(
        db_impl.SetAttr(object_slice[0], schema::kSchemaAttr, schema_slice[0]));
    auto schema_2 = internal::DataItem(internal::AllocateExplicitSchema());
    auto item = test::DataItem(object_slice[0], schema_2, db);
    EXPECT_THAT(ToObject(item, /*validate_schema=*/false),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataItem(object_slice[0], schema::kObject, db))));
    auto expected_db = DataBag::EmptyMutable();
    auto& expected_db_impl = *expected_db->GetMutableImpl();
    ASSERT_OK(expected_db_impl.SetAttr(object_slice[0], schema::kSchemaAttr,
                                       schema_2));
    EXPECT_THAT(db->GetImpl(), DataBagEqual(expected_db_impl));
  }
}

TEST(Casting, ToObjectImmutableBagWithPrimitives) {
  // A primitive slice with an immutable bag should succeed.
  auto db = DataBag::Empty();
  auto slice = test::DataSlice<int>({1, 2, std::nullopt}, schema::kInt32, db);
  EXPECT_THAT(ToObject(slice),
              IsOkAndHolds(IsEquivalentTo(test::DataSlice<int>(
                  {1, 2, std::nullopt}, schema::kObject, db))));
}

TEST(Casting, ToObjectErrors) {
  auto object_slice = internal::DataSliceImpl::AllocateEmptyObjects(3);
  auto schema_slice = internal::DataSliceImpl::Create(
      3, internal::DataItem(internal::AllocateExplicitSchema()));
  {
    // Immutable bag.
    auto db = DataBag::Empty();
    ASSERT_OK_AND_ASSIGN(
        auto slice,
        DataSlice::Create(object_slice, DataSlice::JaggedShape::FlatFromSize(3),
                          schema_slice[0], db));
    EXPECT_THAT(
        ToObject(slice),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 "cannot embed object schema without a mutable DataBag"));
  }
  {
    // Different schema compared to existing one.
    auto db = DataBag::EmptyMutable();
    ASSERT_OK(db->GetMutableImpl()->SetAttr(object_slice, schema::kSchemaAttr,
                                            schema_slice));
    auto schema_2 = internal::DataItem(internal::AllocateExplicitSchema());

    // Slice.
    ASSERT_OK_AND_ASSIGN(
        auto slice,
        DataSlice::Create(object_slice, DataSlice::JaggedShape::FlatFromSize(3),
                          schema_2, db));
    EXPECT_THAT(
        ToObject(slice),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 absl::StrFormat(
                     "existing schemas %v differ from the provided schema %v",
                     schema_slice, schema_2)));
    // Item.
    auto item = test::DataItem(object_slice[0], schema_2, db);
    EXPECT_THAT(
        ToObject(item),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 absl::StrFormat(
                     "existing schema %v differs from the provided schema %v",
                     schema_slice[0], schema_2)));
  }
  {
    // Missing schema for e.g. OBJECT.
    auto db = DataBag::EmptyMutable();

    // Slice.
    ASSERT_OK_AND_ASSIGN(
        auto slice,
        DataSlice::Create(object_slice, DataSlice::JaggedShape::FlatFromSize(3),
                          internal::DataItem(schema::kObject), db));
    EXPECT_THAT(ToObject(slice), StatusIs(absl::StatusCode::kInvalidArgument,
                                          "missing schema for some objects"));
    // Item.
    auto item = test::DataItem(object_slice[0], schema::kObject, db);
    EXPECT_THAT(
        ToObject(item),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 absl::StrFormat("missing schema for %v", object_slice[0])));
  }
  {
    // No DataBag.
    // Slice.
    ASSERT_OK_AND_ASSIGN(
        auto slice,
        DataSlice::Create(object_slice, DataSlice::JaggedShape::FlatFromSize(3),
                          internal::DataItem(schema::kObject)));
    EXPECT_THAT(
        ToObject(slice),
        StatusIs(
            absl::StatusCode::kInvalidArgument,
            HasSubstr("cannot embed object schema without a mutable DataBag")));
    // Item.
    auto item = test::DataItem(object_slice[0], schema::kObject);
    EXPECT_THAT(
        ToObject(item),
        StatusIs(
            absl::StatusCode::kInvalidArgument,
            HasSubstr("cannot embed object schema without a mutable DataBag")));
  }
}

TEST(Casting, CastToImplicit) {
  {
    // Invalid schema error.
    EXPECT_THAT(CastToImplicit(test::DataItem(std::nullopt, schema::kNone),
                               internal::DataItem(1)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "expected a schema, got 1"));
  }
  {
    // Casting errors and successes.
    // No common schema.
    EXPECT_THAT(
        CastToImplicit(test::DataItem(1, schema::kInt32),
                       internal::DataItem(internal::AllocateExplicitSchema())),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("cannot find a common schema")));
    // Common schema is not the provided schema.
    EXPECT_THAT(CastToImplicit(test::DataItem(1.0f, schema::kFloat32),
                               internal::DataItem(schema::kInt32)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "unsupported implicit cast from FLOAT32 to INT32"));
    // Implicit casting succeeds if the common schema is the provided schema.
    EXPECT_THAT(
        CastToImplicit(test::DataItem(1, schema::kInt32),
                       internal::DataItem(schema::kFloat32)),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(1.0f, schema::kFloat32))));
  }
}

TEST(Casting, CastToImplicit_CoversAllDTypes) {
  // Ensures that all schemas are supported by CastToImplicit.
  // DTypes.
  arolla::meta::foreach_type(schema::supported_dtype_values(), [&](auto tpe) {
    using T = typename decltype(tpe)::type;
    schema::DType schema = schema::GetDType<T>();
    internal::DataItem schema_item(schema);
    EXPECT_THAT(
        CastToImplicit(test::EmptyDataSlice(3, schema::kNone), schema_item),
        IsOkAndHolds(IsEquivalentTo(test::EmptyDataSlice(3, schema_item))));
  });
  // Entities.
  auto schema = internal::DataItem(internal::AllocateExplicitSchema());
  EXPECT_THAT(CastToImplicit(test::EmptyDataSlice(3, schema::kNone), schema),
              IsOkAndHolds(IsEquivalentTo(test::EmptyDataSlice(3, schema))));
}

TEST(Casting, CastToExplicit) {
  {
    // Invalid schema error.
    EXPECT_THAT(CastToExplicit(test::DataItem(std::nullopt, schema::kNone),
                               internal::DataItem(1)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "expected a schema, got 1"));
  }
  {
    // Casting errors and successes.
    // Explicit cast is allowed (if possible) even if the common schema is not
    // the provided schema.
    EXPECT_THAT(
        CastToExplicit(test::DataItem(1.0f, schema::kFloat32),
                       internal::DataItem(schema::kInt32)),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(1, schema::kInt32))));
    // But it can also fail if the explicit cast is not allowed.
    EXPECT_THAT(
        CastToExplicit(test::DataItem(1, schema::kInt32),
                       internal::DataItem(schema::kExpr)),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr(absl::StrFormat("casting a DataSlice with schema "
                                           "INT32 to EXPR is not supported"))));
    auto entity_schema = internal::DataItem(internal::AllocateExplicitSchema());
    EXPECT_THAT(
        CastToExplicit(test::DataItem(1, schema::kInt32), entity_schema),
        StatusIs(
            absl::StatusCode::kInvalidArgument,
            HasSubstr(absl::StrFormat("(deep) casting from INT32 to entity "
                                      "schema %v is currently not supported",
                                      entity_schema))));
    EXPECT_THAT(CastToExplicit(
                    test::DataItem(1, schema::kInt32, DataBag::EmptyMutable()),
                    entity_schema),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         HasSubstr(absl::StrFormat(
                             "(deep) casting from INT32 to entity schema "
                             "ENTITY() with id %v is currently not supported",
                             entity_schema))));
  }
  {
    // Casting to OBJECT with embedding.
    auto obj = internal::DataItem(internal::AllocateSingleObject());
    auto schema_1 = internal::DataItem(internal::AllocateExplicitSchema());
    auto schema_2 = internal::DataItem(internal::AllocateExplicitSchema());

    auto db = DataBag::EmptyMutable();
    auto& db_impl = *db->GetMutableImpl();
    ASSERT_OK(db_impl.SetAttr(obj, schema::kSchemaAttr, schema_1));

    auto item = test::DataItem(obj, schema_2, db);
    // With validation -> failure.
    EXPECT_THAT(
        CastToExplicit(item, internal::DataItem(schema::kObject)),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 absl::StrFormat(
                     "existing schema %v differs from the provided schema %v",
                     schema_1, schema_2)));

    // Without validation -> success.
    EXPECT_THAT(
        CastToExplicit(item, internal::DataItem(schema::kObject),
                       {.validate_schema = false}),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(obj, schema::kObject, db))));
    auto expected_db = DataBag::EmptyMutable();
    auto& expected_db_impl = *expected_db->GetMutableImpl();
    ASSERT_OK(expected_db_impl.SetAttr(obj, schema::kSchemaAttr, schema_2));
    EXPECT_THAT(db->GetImpl(), DataBagEqual(expected_db_impl));
  }
}

TEST_P(DeepCastingTest, CastToExplicit_Nested) {
  auto db_ptr = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto& db, db_ptr->GetMutableImpl());
  auto obj_ids = AllocateEmptyObjects(6);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];
  auto b0 = obj_ids[3];
  auto b1 = obj_ids[4];
  auto b2 = obj_ids[5];
  auto schema_a = AllocateSchema();
  auto schema_b = AllocateSchema();
  auto schema_b_updated = AllocateSchema();
  auto schema_a_updated = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(
      auto ds,
      DataSlice::Create(
          internal::DataSliceImpl::Create(
              arolla::CreateDenseArray<internal::DataItem>({a0, a1, a2})),
          DataSlice::JaggedShape::FlatFromSize(3), schema_a, db_ptr));

  TriplesT data_triples = {
      {a0, {{"self", a0}, {"b", b0}}},
      {a1, {{"self", a1}, {"b", b1}}},
      {a2, {{"self", a2}, {"b", b2}}},
      {b0, {{"x", internal::DataItem(0)}, {"y", internal::DataItem(10)}}},
      {b1, {{"x", internal::DataItem(1)}, {"y", internal::DataItem(11)}}},
      {b2, {{"x", internal::DataItem(2)}, {"y", internal::DataItem(12)}}}};
  TriplesT schema_triples = {
      {schema_a, {{"self", schema_a}, {"b", schema_b}}},
      {schema_b,
       {{"x", internal::DataItem(schema::kInt32)},
        {"y", internal::DataItem(schema::kInt32)}}},
      {schema_a_updated, {{"self", schema_a_updated}, {"b", schema_b_updated}}},
      {schema_b_updated, {{"y", internal::DataItem(schema::kFloat32)}}}};
  SetDataTriples(db, data_triples);
  SetSchemaTriples(db, schema_triples);
  SetSchemaTriples(db, GenSchemaTriplesFoTests());
  SetDataTriples(db, GenDataTriplesForTest());
  auto itemid = AllocateEmptyObjects(3);

  ASSERT_THAT(
      CastToExplicit(ds, schema_a_updated),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          AllOf(HasSubstr("DataSlice with schema ENTITY"),
                HasSubstr(absl::StrFormat(
                    "with id %v\n\ncannot be cast to entity schema ENTITY",
                    schema_a)),
                HasSubstr(absl::StrFormat("with id %v", schema_a_updated)))));

  ASSERT_THAT(
      CastToExplicit(ds, schema_a_updated, {.allow_new_attrs = true}),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          AllOf(HasSubstr("DataSlice with schema ENTITY"),
                HasSubstr(absl::StrFormat(
                    "with id %v\n\ncannot be cast to entity schema ENTITY",
                    schema_a)),
                HasSubstr(absl::StrFormat("with id %v", schema_a_updated)))));

  ASSERT_OK_AND_ASSIGN(
    auto result,
      CastToExplicit(ds, schema_a_updated, {.allow_removing_attrs = true}));

  TriplesT expected_data_triples = {{a0, {{"self", a0}, {"b", b0}}},
                                    {a1, {{"self", a1}, {"b", b1}}},
                                    {a2, {{"self", a2}, {"b", b2}}},
                                    {b0, {{"y", internal::DataItem(10.)}}},
                                    {b1, {{"y", internal::DataItem(11.)}}},
                                    {b2, {{"y", internal::DataItem(12.)}}}};
  TriplesT expected_schema_triples = {
      {schema_a_updated, {{"self", schema_a_updated}, {"b", schema_b_updated}}},
      {schema_b_updated, {{"y", internal::DataItem(schema::kFloat32)}}}};

  const auto& result_db = result.GetBag()->GetImpl();
  auto expected_db = internal::DataBagImpl::CreateEmptyDatabag();
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCastingTest, CastToExplicit_NestedNewAttr) {
  auto db_ptr = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto& db, db_ptr->GetMutableImpl());
  auto obj_ids = AllocateEmptyObjects(6);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];
  auto b0 = obj_ids[3];
  auto b1 = obj_ids[4];
  auto b2 = obj_ids[5];
  auto schema_a = AllocateSchema();
  auto schema_b = AllocateSchema();
  auto schema_b_updated = AllocateSchema();
  auto schema_a_updated = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(
      auto ds,
      DataSlice::Create(
          internal::DataSliceImpl::Create(
              arolla::CreateDenseArray<internal::DataItem>({a0, a1, a2})),
          DataSlice::JaggedShape::FlatFromSize(3), schema_a, db_ptr));

  TriplesT data_triples = {
      {a0, {{"self", a0}, {"b", b0}}},
      {a1, {{"self", a1}, {"b", b1}}},
      {a2, {{"self", a2}, {"b", b2}}},
      {b0, {{"x", internal::DataItem(0)}}},
      {b1, {{"x", internal::DataItem(1)}}},
      {b2, {{"x", internal::DataItem(2)}}}};
  TriplesT schema_triples = {
      {schema_a, {{"self", schema_a}, {"b", schema_b}}},
      {schema_b, {{"x", internal::DataItem(schema::kInt32)}}},
      {schema_a_updated, {{"self", schema_a_updated}, {"b", schema_b_updated}}},
      {schema_b_updated,
       {{"x", internal::DataItem(schema::kFloat32)},
        {"y", internal::DataItem(schema::kFloat32)}}}};
  SetDataTriples(db, data_triples);
  SetSchemaTriples(db, schema_triples);
  SetSchemaTriples(db, GenSchemaTriplesFoTests());
  SetDataTriples(db, GenDataTriplesForTest());
  auto itemid = AllocateEmptyObjects(3);

  ASSERT_THAT(
      CastToExplicit(ds, schema_a_updated),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          AllOf(HasSubstr("DataSlice with schema ENTITY"),
                HasSubstr(absl::StrFormat(
                    "with id %v\n\ncannot be cast to entity schema ENTITY",
                    schema_a)),
                HasSubstr(absl::StrFormat("with id %v", schema_a_updated)))));

  ASSERT_THAT(
      CastToExplicit(ds, schema_a_updated, {.allow_removing_attrs = true}),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          AllOf(HasSubstr("DataSlice with schema ENTITY"),
                HasSubstr(absl::StrFormat(
                    "with id %v\n\ncannot be cast to entity schema ENTITY",
                    schema_a)),
                HasSubstr(absl::StrFormat("with id %v", schema_a_updated)))));

  ASSERT_OK_AND_ASSIGN(
    auto result,
      CastToExplicit(ds, schema_a_updated, {.allow_new_attrs = true}));

  TriplesT expected_data_triples = {{a0, {{"self", a0}, {"b", b0}}},
                                    {a1, {{"self", a1}, {"b", b1}}},
                                    {a2, {{"self", a2}, {"b", b2}}},
                                    {b0, {{"x", internal::DataItem(0.)}}},
                                    {b1, {{"x", internal::DataItem(1.)}}},
                                    {b2, {{"x", internal::DataItem(2.)}}}};
  TriplesT expected_schema_triples = {
      {schema_a_updated, {{"self", schema_a_updated}, {"b", schema_b_updated}}},
      {schema_b_updated,
       {{"x", internal::DataItem(schema::kFloat32)},
        {"y", internal::DataItem(schema::kFloat32)}}}};

  const auto& result_db = result.GetBag()->GetImpl();
  auto expected_db = internal::DataBagImpl::CreateEmptyDatabag();
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCastingTest, CastToExplicit_DeepListsSlice) {
  auto db_ptr = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto& db, db_ptr->GetMutableImpl());
  auto lists = AllocateEmptyLists(3);
  auto values = AllocateEmptyObjects(7);
  auto edge = test::EdgeFromSplitPoints({0, 3, 5, 7});
  ASSERT_OK(db.ExtendLists(lists, values, edge));
  auto item_schema = AllocateSchema();
  auto list_schema = AllocateSchema();
  auto item_schema_updated = AllocateSchema();
  auto list_schema_updated = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(
      auto ds, DataSlice::Create(lists, DataSlice::JaggedShape::FlatFromSize(3),
                                 list_schema, db_ptr));

  TriplesT data_triples = {{values[0], {{"x", internal::DataItem(1)}}},
                           {values[1], {{"x", internal::DataItem(2)}}},
                           {values[2], {{"x", internal::DataItem(3)}}},
                           {values[3], {{"x", internal::DataItem(4)}}},
                           {values[4], {{"x", internal::DataItem(5)}}},
                           {values[5], {{"x", internal::DataItem(6)}}},
                           {values[6], {{"x", internal::DataItem(7)}}}};
  TriplesT schema_triples = {
      {list_schema, {{schema::kListItemsSchemaAttr, item_schema}}},
      {item_schema, {{"x", internal::DataItem(schema::kInt32)}}},
      {list_schema_updated,
       {{schema::kListItemsSchemaAttr, item_schema_updated}}},
      {item_schema_updated, {{"x", internal::DataItem(schema::kFloat32)}}},
  };
  SetDataTriples(db, data_triples);
  SetSchemaTriples(db, schema_triples);
  SetSchemaTriples(db, GenSchemaTriplesFoTests());
  SetDataTriples(db, GenDataTriplesForTest());
  auto itemid = AllocateEmptyLists(3);

  ASSERT_OK_AND_ASSIGN(
      auto result, CastToExplicit(ds, list_schema_updated));

  auto expected_db = internal::DataBagImpl::CreateEmptyDatabag();
  TriplesT expected_data_triples = {
      {values[0], {{"x", internal::DataItem(1.)}}},
      {values[1], {{"x", internal::DataItem(2.)}}},
      {values[2], {{"x", internal::DataItem(3.)}}},
      {values[3], {{"x", internal::DataItem(4.)}}},
      {values[4], {{"x", internal::DataItem(5.)}}},
      {values[5], {{"x", internal::DataItem(6.)}}},
      {values[6], {{"x", internal::DataItem(7.)}}}};
  TriplesT expected_schema_triples = {
      {list_schema_updated,
       {{schema::kListItemsSchemaAttr, item_schema_updated}}},
      {item_schema_updated, {{"x", internal::DataItem(schema::kFloat32)}}},
  };

  const auto& result_db = result.GetBag()->GetImpl();
  ASSERT_OK(expected_db->ExtendLists(lists, values, edge));
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCastingTest, CastToExplicit_DeepListsSlice_Error) {
  auto db_ptr = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto& db, db_ptr->GetMutableImpl());
  auto lists = AllocateEmptyLists(3);
  auto values = AllocateEmptyObjects(7);
  auto edge = test::EdgeFromSplitPoints({0, 3, 5, 7});
  ASSERT_OK(db.ExtendLists(lists, values, edge));
  auto item_schema = AllocateSchema();
  auto list_schema = AllocateSchema();
  auto item_schema_updated = AllocateSchema();
  auto list_schema_updated = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(
      auto ds, DataSlice::Create(lists, DataSlice::JaggedShape::FlatFromSize(3),
                                 list_schema, db_ptr));

  TriplesT data_triples = {{values[0], {{"x", internal::DataItem(1)}}},
                           {values[1], {{"x", internal::DataItem(2)}}},
                           {values[2], {{"x", internal::DataItem(3)}}},
                           {values[3], {{"x", internal::DataItem(4)}}},
                           {values[4], {{"x", internal::DataItem(5)}}},
                           {values[5], {{"x", internal::DataItem(6)}}},
                           {values[6], {{"x", internal::DataItem(7)}}}};
  TriplesT schema_triples = {
      {list_schema, {{schema::kListItemsSchemaAttr, item_schema}}},
      {item_schema, {{"x", internal::DataItem(schema::kInt32)}}},
      {list_schema_updated,
       {{schema::kListItemsSchemaAttr, item_schema_updated}}},
      {item_schema_updated, {{"x", internal::DataItem(schema::kExpr)}}},
  };
  SetDataTriples(db, data_triples);
  SetSchemaTriples(db, schema_triples);
  SetSchemaTriples(db, GenSchemaTriplesFoTests());
  SetDataTriples(db, GenDataTriplesForTest());
  auto itemid = AllocateEmptyLists(3);

  EXPECT_THAT(
      CastToExplicit(ds, list_schema_updated),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          HasSubstr(absl::StrFormat(
              "DataSlice with schema LIST[ENTITY(x=INT32)] with id %v\n\ncannot"
              " be cast to entity schema LIST[ENTITY(x=EXPR)] with id %v;\n\n"
              "modified:\nold_schema.__items__.x:\n"
              "DataItem(INT32, schema: SCHEMA)\n"
              "-> new_schema.__items__.x:\n"
              "DataItem(EXPR, schema: SCHEMA)",
              list_schema, list_schema_updated))));
}

TEST_P(DeepCastingTest, CastToExplicit_DeepAttributesMismatch) {
  auto db_ptr = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto& db, db_ptr->GetMutableImpl());
  auto ds = AllocateEmptyObjects(7);
  auto root_schema = AllocateSchema();
  auto a_schema = AllocateSchema();
  auto b_schema = AllocateSchema();
  auto new_root_schema = AllocateSchema();
  auto new_a_schema = AllocateSchema();
  auto new_b_schema = AllocateSchema();
  auto new_c_schema = AllocateSchema();

  TriplesT data_triples = {
      {ds[0], {{"a", ds[3]}, {"b", ds[4]}}},
      {ds[1], {{"a", ds[5]}, {"b", ds[6]}}},
      {ds[3], {{"x", internal::DataItem(3)}}},
      {ds[5], {{"x", internal::DataItem(1)}}},
      {ds[4], {{"foo", internal::DataItem(arolla::Text("bar"))}}}};
  TriplesT schema_triples = {
      {root_schema, {{"a", a_schema}, {"b", b_schema}}},
      {a_schema, {{"x", internal::DataItem(schema::kInt32)}}},
      {b_schema, {{"foo", internal::DataItem(schema::kString)}}},
      {new_root_schema,
       {{"a", new_a_schema}, {"b", new_b_schema}, {"c", new_c_schema}}},
      {new_a_schema, {{"x", internal::DataItem(schema::kExpr)}}},
      {new_b_schema, {{"foo", internal::DataItem(schema::kItemId)}}},
      {new_c_schema, {{"bar", internal::DataItem(schema::kBool)}}}};
  SetDataTriples(db, data_triples);
  SetSchemaTriples(db, schema_triples);
  SetSchemaTriples(db, GenSchemaTriplesFoTests());
  SetDataTriples(db, GenDataTriplesForTest());
  ASSERT_OK_AND_ASSIGN(
      auto root_ds,
      DataSlice::Create(ds, DataSlice::JaggedShape::FlatFromSize(7),
                        root_schema, db_ptr));

  EXPECT_THAT(
      CastToExplicit(root_ds, new_root_schema),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          AllOf(HasSubstr(absl::StrFormat(
                    "DataSlice with schema ENTITY(a=ENTITY(x=INT32), "
                    "b=ENTITY(foo=STRING)) with id %v\n\ncannot be cast to "
                    "entity schema ENTITY(a=ENTITY(x=EXPR), "
                    "b=ENTITY(foo=ITEMID), c=ENTITY(bar=BOOLEAN)) with id %v;",
                    root_schema, new_root_schema)),
                HasSubstr("modified:\nold_schema.a.x:\nDataItem(INT32, schema: "
                          "SCHEMA)\n-> new_schema.a.x:\nDataItem(EXPR, schema: "
                          "SCHEMA)"),
                HasSubstr(
                    "modified:\nold_schema.b.foo:\nDataItem(STRING, schema: "
                    "SCHEMA)\n-> new_schema.b.foo:\nDataItem(ITEMID, schema: "
                    "SCHEMA)"),
                HasSubstr("added:\nnew_schema.c:\nDataItem(ENTITY(bar=BOOLEAN),"
                          " schema: SCHEMA)"))));
}

TEST_P(DeepCastingTest, CastToExplicit_DeepAttributesIncompatibleOnlyInError) {
  auto db_ptr = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto& db, db_ptr->GetMutableImpl());
  auto ds = AllocateEmptyObjects(7);
  auto root_schema = AllocateSchema();
  auto a_schema = AllocateSchema();
  auto b_schema = AllocateSchema();
  auto c_schema = AllocateSchema();
  auto new_root_schema = AllocateSchema();
  auto new_a_schema = AllocateSchema();
  auto new_b_schema = AllocateSchema();

  TriplesT data_triples = {
      {ds[0], {{"a", ds[3]}, {"b", ds[4]}}},
      {ds[1], {{"a", ds[5]}, {"b", ds[6]}}},
      {ds[3], {{"x", internal::DataItem(3)}}},
      {ds[5], {{"x", internal::DataItem(1)}}},
      {ds[4], {{"foo", internal::DataItem(arolla::Text("bar"))}}}};
  TriplesT schema_triples = {
      {root_schema, {{"a", a_schema}, {"b", b_schema}, {"c", c_schema}}},
      {a_schema, {{"x", internal::DataItem(schema::kInt32)}}},
      {b_schema, {{"foo", internal::DataItem(schema::kString)}}},
      {c_schema, {{"bar", internal::DataItem(schema::kBool)}}},
      {new_root_schema, {{"a", new_a_schema}, {"b", new_b_schema}}},
      {new_a_schema, {{"x", internal::DataItem(schema::kFloat64)}}},
      {new_b_schema, {{"foo", internal::DataItem(schema::kItemId)}}}};
  SetDataTriples(db, data_triples);
  SetSchemaTriples(db, schema_triples);
  SetSchemaTriples(db, GenSchemaTriplesFoTests());
  SetDataTriples(db, GenDataTriplesForTest());
  ASSERT_OK_AND_ASSIGN(
      auto root_ds,
      DataSlice::Create(ds, DataSlice::JaggedShape::FlatFromSize(7),
                        root_schema, db_ptr));

  EXPECT_THAT(
      CastToExplicit(root_ds, new_root_schema, {.allow_removing_attrs = true}),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          absl::StrFormat(
              "DataSlice with schema ENTITY(a=ENTITY(x=INT32), "
              "b=ENTITY(foo=STRING), c=ENTITY(bar=BOOLEAN)) with id %v\n\n"
              "cannot be cast to entity schema ENTITY(a=ENTITY(x=FLOAT64), "
              "b=ENTITY(foo=ITEMID)) with id "
              "%v;\n\nmodified:\nold_schema.b.foo:\nDataItem(STRING, schema: "
              "SCHEMA)\n-> new_schema.b.foo:\nDataItem(ITEMID, schema: SCHEMA)",
              root_schema, new_root_schema)));
}

TEST(Casting, CastToExplicit_CoversAllDTypes) {
  // Ensures that all schemas are supported by CastToExplicit.
  // DTypes.
  arolla::meta::foreach_type(schema::supported_dtype_values(), [&](auto tpe) {
    using T = typename decltype(tpe)::type;
    schema::DType schema = schema::GetDType<T>();
    internal::DataItem schema_item(schema);
    EXPECT_THAT(
        CastToExplicit(test::EmptyDataSlice(3, schema::kNone), schema_item),
        IsOkAndHolds(IsEquivalentTo(test::EmptyDataSlice(3, schema_item))));
  });
  // Entities.
  auto schema = internal::DataItem(internal::AllocateExplicitSchema());
  EXPECT_THAT(
      CastToExplicit(test::EmptyDataSlice(3, schema::kNone), schema),
      IsOkAndHolds(IsEquivalentTo(test::EmptyDataSlice(3, schema))));
}

TEST(Casting, CastToNarrow) {
  {
    // Invalid schema error.
    EXPECT_THAT(CastToNarrow(test::DataItem(std::nullopt, schema::kNone),
                             internal::DataItem(1)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "expected a schema, got 1"));
  }
  {
    // Casting errors and successes.
    // No common schema.
    EXPECT_THAT(
        CastToNarrow(test::DataItem(1, schema::kInt32),
                     internal::DataItem(internal::AllocateExplicitSchema())),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("cannot find a common schema")));
    // Common schema is not the provided schema.
    EXPECT_THAT(CastToNarrow(test::DataItem(1.0f, schema::kFloat32),
                             internal::DataItem(schema::kInt32)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "unsupported narrowing cast to INT32 for the given "
                         "FLOAT32 DataSlice"));
    // Narrowed schema is not implicitly castable to provided schema.
    EXPECT_THAT(CastToNarrow(test::DataItem(1.0f, schema::kObject),
                             internal::DataItem(schema::kInt32)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "unsupported narrowing cast to INT32 for the given "
                         "OBJECT DataSlice"));
    // Casting succeeds if the common schema is the provided schema.
    EXPECT_THAT(
        CastToNarrow(test::DataItem(1, schema::kInt32),
                     internal::DataItem(schema::kFloat32)),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(1.0f, schema::kFloat32))));
    // Casting succeeds if the narrowed schema is implicitly castable to the
    // provided schema.
    EXPECT_THAT(
        CastToNarrow(test::DataItem(1, schema::kObject),
                     internal::DataItem(schema::kFloat32)),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(1.0f, schema::kFloat32))));
    EXPECT_THAT(CastToNarrow(test::MixedDataSlice<int, int64_t>(
                                 {1, std::nullopt}, {std::nullopt, int64_t{2}},
                                 schema::kObject),
                             internal::DataItem(schema::kInt64)),
                IsOkAndHolds(IsEquivalentTo(test::DataSlice<int64_t>(
                    {int64_t{1}, int64_t{2}}, schema::kInt64))));
    // Casting to narrowed explicit entity schema.
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto entity, EntityCreator::FromAttrs(db, {}, {}));
    ASSERT_OK_AND_ASSIGN(auto obj, entity.EmbedSchema());
    EXPECT_THAT(CastToNarrow(obj, entity.GetSchemaImpl()),
                IsOkAndHolds(IsEquivalentTo(entity)));
    // Casting to narrowed implicit entity schema fails.
    ASSERT_OK_AND_ASSIGN(obj, ObjectCreator::FromAttrs(db, {}, {}));
    ASSERT_OK_AND_ASSIGN(auto obj_schema, obj.GetObjSchema());
    EXPECT_THAT(
        CastToNarrow(obj, obj_schema.item()),
        StatusIs(
            absl::StatusCode::kInvalidArgument,
            HasSubstr(
                "DataSlice cannot have an implicit schema as its schema")));
    // But casting to OBJECT again naturally works.
    EXPECT_THAT(CastToNarrow(obj, internal::DataItem(schema::kObject)),
                IsOkAndHolds(IsEquivalentTo(obj)));
  }
}

TEST(Casting, CastToNarrow_CoversAllDTypes) {
  // Ensures that all schemas are supported by CastToNarrow.
  // DTypes.
  arolla::meta::foreach_type(schema::supported_dtype_values(), [&](auto tpe) {
    using T = typename decltype(tpe)::type;
    schema::DType schema = schema::GetDType<T>();
    internal::DataItem schema_item(schema);
    EXPECT_THAT(
        CastToNarrow(test::EmptyDataSlice(3, schema::kNone), schema_item),
        IsOkAndHolds(IsEquivalentTo(test::EmptyDataSlice(3, schema_item))));
  });
  // Entities.
  auto schema = internal::DataItem(internal::AllocateExplicitSchema());
  EXPECT_THAT(CastToNarrow(test::EmptyDataSlice(3, schema::kNone), schema),
              IsOkAndHolds(IsEquivalentTo(test::EmptyDataSlice(3, schema))));
}

TEST(Alignment, AlignSchemas) {
  auto slice_float =
      test::DataSlice<float>({3.0f, 2.0f, 1.0f}, schema::kFloat32);
  auto slice_int = test::DataSlice<int>({1, 2, 3}, schema::kInt32);
  auto item_int = test::DataItem(1, schema::kInt32);
  auto item_obj =
      test::DataItem(internal::AllocateSingleObject(), schema::kObject);
  {
    // Single alignment - slice.
    ASSERT_OK_AND_ASSIGN(auto res, AlignSchemas({slice_int}));
    EXPECT_THAT(res.slices, ElementsAre(IsEquivalentTo(slice_int)));
    EXPECT_THAT(res.common_schema,
                IsEquivalentTo(internal::DataItem(schema::kInt32)));
  }
  {
    // Single alignment - item.
    ASSERT_OK_AND_ASSIGN(auto res, AlignSchemas({item_int}));
    EXPECT_THAT(res.slices, ElementsAre(IsEquivalentTo(item_int)));
    EXPECT_THAT(res.common_schema,
                IsEquivalentTo(internal::DataItem(schema::kInt32)));
  }
  {
    // Multiple alignment - same schema.
    ASSERT_OK_AND_ASSIGN(auto res, AlignSchemas({slice_int, item_int}));
    EXPECT_THAT(res.slices, ElementsAre(IsEquivalentTo(slice_int),
                                        IsEquivalentTo(item_int)));
    EXPECT_THAT(res.common_schema,
                IsEquivalentTo(internal::DataItem(schema::kInt32)));
  }
  {
    // Multiple alignment - different schema.
    ASSERT_OK_AND_ASSIGN(auto res,
                         AlignSchemas({slice_int, item_int, slice_float}));
    EXPECT_THAT(
        res.slices,
        ElementsAre(IsEquivalentTo(test::DataSlice<float>({1.0f, 2.0f, 3.0f},
                                                          schema::kFloat32)),
                    IsEquivalentTo(test::DataItem(1.0f, schema::kFloat32)),
                    IsEquivalentTo(slice_float)));
    EXPECT_THAT(res.common_schema,
                IsEquivalentTo(internal::DataItem(schema::kFloat32)));
  }
  {
    // Alignment with objects.
    ASSERT_OK_AND_ASSIGN(auto res, AlignSchemas({item_obj, item_int}));
    EXPECT_THAT(
        res.slices,
        ElementsAre(IsEquivalentTo(item_obj),
                    IsEquivalentTo(test::DataItem(1, schema::kObject))));
    EXPECT_THAT(res.common_schema,
                IsEquivalentTo(internal::DataItem(schema::kObject)));
  }
}

TEST(Alignment, AlignSchemas_Errors) {
  {
    // Invalid arity.
    EXPECT_THAT(AlignSchemas({}), StatusIs(absl::StatusCode::kInvalidArgument,
                                           "expected at least one slice"));
  }
  {
    // No common schema.
    auto item_int = test::DataItem(1, schema::kInt32);
    auto item_itemid =
        test::DataItem(internal::AllocateSingleObject(), schema::kItemId);
    EXPECT_THAT(AlignSchemas({item_int, item_itemid}),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         HasSubstr("cannot find a common schema")));
  }
}

TEST(DeepCastTest, IsProbablyDeepCastableTo) {
  internal::DataItem entity_schema(internal::AllocateExplicitSchema());
  struct TestCase {
    internal::DataItem from;
    internal::DataItem to;
    bool expected;
  };
  const TestCase kCases[] = {
      // OBJECT target allows everything except ITEMID.
      {internal::DataItem(schema::kInt32), internal::DataItem(schema::kObject),
       true},
      {entity_schema, internal::DataItem(schema::kObject), true},
      {internal::DataItem(schema::kObject), internal::DataItem(schema::kObject),
       true},
      {internal::DataItem(schema::kNone), internal::DataItem(schema::kObject),
       true},
      {internal::DataItem(schema::kSchema), internal::DataItem(schema::kObject),
       true},
      {internal::DataItem(schema::kItemId), internal::DataItem(schema::kObject),
       false},
      // Non-OBJECT targets delegate to IsProbablyCastableTo.
      {internal::DataItem(schema::kInt32), internal::DataItem(schema::kFloat64),
       true},
      {internal::DataItem(schema::kInt32), internal::DataItem(schema::kMask),
       false},
      {entity_schema, entity_schema, true},
      {internal::DataItem(schema::kItemId), entity_schema, false},
  };
  for (const auto& [from, to, expected] : kCases) {
    SCOPED_TRACE(absl::StrFormat("%v -> %v", from, to));
    EXPECT_EQ(casting_internal::IsProbablyDeepCastableTo(from, to), expected);
  }
}

absl::StatusOr<DataSlice> RunDeepCast(
    const DataSlice& x, const DataSlice& schema,
    internal::DeepCastParams params = {},
    std::optional<internal::DeepCastOp::CastingCallback> cast_data_cb =
        std::nullopt) {
  return casting_internal::DeepCast(x, schema, params,
                                    casting_internal::IsProbablyDeepCastableTo,
                                    cast_data_cb);
}

TEST(DeepCastTest, BaglessObjectToObject) {
  DataSlice object_schema = test::Schema(schema::kObject);

  // Primitives and DTypes stay bagless.
  auto bagless_obj_prims = test::MixedDataSlice<int, schema::DType>(
      {1, std::nullopt}, {std::nullopt, schema::kInt32});
  EXPECT_THAT(RunDeepCast(bagless_obj_prims, object_schema),
              IsOkAndHolds(IsEquivalentTo(bagless_obj_prims)));

  // Non-schema ObjectIds error with "without DataBag".
  auto bagless_obj_with_id = test::MixedDataSlice<int, internal::ObjectId>(
      {1, std::nullopt}, {std::nullopt, internal::AllocateSingleObject()});
  EXPECT_THAT(RunDeepCast(bagless_obj_with_id, object_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("without DataBag")));

  // Struct schema ObjectIds bypass the bagless guard and report the schema
  // conversion error instead of "without DataBag".
  internal::ObjectId schema_id = internal::AllocateExplicitSchema();
  EXPECT_THAT(
      RunDeepCast(test::DataItem(schema_id, schema::kObject), object_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("cannot convert schema value")));

  auto bagless_obj_schema_slice = test::MixedDataSlice<int, internal::ObjectId>(
      {1, std::nullopt}, {std::nullopt, schema_id});
  EXPECT_THAT(RunDeepCast(bagless_obj_schema_slice, object_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot convert schema value")));
}

TEST(DeepCastTest, DeepDiffFormattingSameSchemaIdAcrossSeparateBags) {
  auto src_db = DataBag::EmptyMutable();
  auto target_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto named_src_schema,
                       CreateNamedSchema(src_db, "SharedName", {"x"},
                                         {test::Schema(schema::kInt32)}));
  ASSERT_OK_AND_ASSIGN(auto named_target_schema,
                       CreateNamedSchema(target_db, "SharedName", {"y"},
                                         {test::Schema(schema::kInt32)}));
  ASSERT_EQ(named_src_schema.item(), named_target_schema.item());
  ASSERT_OK_AND_ASSIGN(
      auto named_entity,
      EntityCreator::FromAttrs(src_db, {"x"}, {test::DataItem(7)},
                               named_src_schema));
  EXPECT_THAT(
      RunDeepCast(named_entity, named_target_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               AllOf(HasSubstr("cannot be cast to entity schema"),
                     HasSubstr("old_schema.x"), HasSubstr("new_schema.y"))));
}

TEST(DeepCastTest, NonInvalidArgumentErrorPreserved) {
  auto src_db = DataBag::EmptyMutable();
  auto target_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto inner, EntityCreator::FromAttrs(src_db, {"v"}, {test::DataItem(1)}));
  ASSERT_OK_AND_ASSIGN(
      auto mismatched_inner,
      EntityCreator::FromAttrs(target_db, {"y"}, {test::DataItem(1)}));
  ASSERT_OK_AND_ASSIGN(auto src_with_sub,
                       EntityCreator::FromAttrs(src_db, {"x", "sub"},
                                                {test::DataItem(1), inner}));
  ASSERT_OK_AND_ASSIGN(
      auto target_with_mismatched_sub,
      EntityCreator::FromAttrs(target_db, {"x", "sub"},
                               {test::DataItem(1), mismatched_inner}));
  auto cancelling_cb =
      [](const internal::DataSliceImpl&, const internal::DataItem&,
         const internal::DataItem&) -> absl::StatusOr<internal::DataSliceImpl> {
    return absl::CancelledError("operation cancelled");
  };
  EXPECT_THAT(
      RunDeepCast(src_with_sub, target_with_mismatched_sub.GetSchema(),
                  /*params=*/{}, cancelling_cb),
      StatusIs(absl::StatusCode::kCancelled, HasSubstr("operation cancelled")));
}

}  // namespace
}  // namespace koladata
