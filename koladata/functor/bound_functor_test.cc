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
#include "koladata/functor/bound_functor.h"

#include <cstdint>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/types/span.h"
#include "arolla/derived_qtype/labeled_qtype.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/quote.h"
#include "arolla/qtype/derived_qtype.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/qtype/unspecified_qtype.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/expr/expr_operators.h"
#include "koladata/functor/functor.h"
#include "koladata/functor/signature_utils.h"
#include "koladata/signature.h"

namespace koladata::functor {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;

arolla::TypedValue MakeBoundFunctorValue(
    const DataSlice& fn, absl::Span<const arolla::TypedRef> prefix_args) {
  std::vector<arolla::TypedRef> fields;
  fields.reserve(1 + prefix_args.size());
  fields.push_back(arolla::TypedRef::FromValue(fn));
  fields.insert(fields.end(), prefix_args.begin(), prefix_args.end());
  arolla::TypedValue tup = arolla::MakeTuple(fields);
  arolla::QTypePtr bound_qtype =
      arolla::GetLabeledQType(tup.GetType(), kBoundFunctorQTypeLabel);
  return arolla::UnsafeDowncastDerivedQValue(bound_qtype, tup);
}

TEST(BoundFunctorTest, QTypeChecks) {
  auto ds_qtype = arolla::GetQType<DataSlice>();
  auto int_qtype = arolla::GetQType<int32_t>();
  auto tuple_qtype = arolla::MakeTupleQType({ds_qtype, int_qtype});
  auto bound_qtype =
      arolla::GetLabeledQType(tuple_qtype, kBoundFunctorQTypeLabel);
  auto empty_prefix_bound_qtype = arolla::GetLabeledQType(
      arolla::MakeTupleQType({ds_qtype}), kBoundFunctorQTypeLabel);

  EXPECT_FALSE(IsBoundFunctorQType(nullptr));
  EXPECT_FALSE(IsBoundFunctorQType(ds_qtype));
  EXPECT_FALSE(IsBoundFunctorQType(tuple_qtype));
  EXPECT_FALSE(IsBoundFunctorQType(arolla::GetLabeledQType(tuple_qtype, "x")));
  EXPECT_FALSE(IsBoundFunctorQType(arolla::GetLabeledQType(
      arolla::MakeTupleQType({}), kBoundFunctorQTypeLabel)));
  EXPECT_FALSE(IsBoundFunctorQType(arolla::GetLabeledQType(
      arolla::MakeTupleQType({int_qtype}), kBoundFunctorQTypeLabel)));
  EXPECT_TRUE(IsBoundFunctorQType(bound_qtype));
  EXPECT_TRUE(IsBoundFunctorQType(empty_prefix_bound_qtype));

  EXPECT_TRUE(IsFunctorOrBoundFunctorQType(ds_qtype));
  EXPECT_TRUE(IsFunctorOrBoundFunctorQType(bound_qtype));
  EXPECT_TRUE(IsFunctorOrBoundFunctorQType(empty_prefix_bound_qtype));
  EXPECT_FALSE(IsFunctorOrBoundFunctorQType(tuple_qtype));
  EXPECT_FALSE(IsFunctorOrBoundFunctorQType(arolla::GetUnspecifiedQType()));
}

TEST(BoundFunctorTest, CallBoundAndPlainFunctor) {
  ASSERT_OK_AND_ASSIGN(auto input_container,
                       expr::InputContainer::Create("I"));
  ASSERT_OK_AND_ASSIGN(auto input_a, input_container.CreateInput("a"));
  ASSERT_OK_AND_ASSIGN(auto input_b, input_container.CreateInput("b"));
  ASSERT_OK_AND_ASSIGN(auto add_expr,
                       arolla::expr::CallOp("math.add", {input_a, input_b}));
  ASSERT_OK_AND_ASSIGN(
      auto sig,
      Signature::Create({
          {.name = "a", .kind = Signature::Parameter::Kind::kPositionalOnly},
          {.name = "b",
           .kind = Signature::Parameter::Kind::kPositionalOrKeyword},
      }));
  ASSERT_OK_AND_ASSIGN(auto koda_sig, CppSignatureToKodaSignature(sig));
  ASSERT_OK_AND_ASSIGN(
      auto fn,
      CreateFunctor(DataSlice::CreatePrimitive(
                        arolla::expr::ExprQuote(std::move(add_expr))),
                    koda_sig, {}, {}));

  auto arg_a = arolla::TypedValue::FromValue(int32_t{10});
  auto arg_b = arolla::TypedValue::FromValue(int32_t{32});
  arolla::TypedValue bound = MakeBoundFunctorValue(fn, {arg_a.AsRef()});

  ASSERT_OK_AND_ASSIGN(
      auto res,
      CallBoundFunctorWithCompilationCache(bound.AsRef(), {arg_b.AsRef()}, {}));
  EXPECT_EQ(res.UnsafeAs<int32_t>(), 42);

  // Keyword arguments align as a suffix after prepending prefix args.
  ASSERT_OK_AND_ASSIGN(auto kw_res,
                       CallBoundFunctorWithCompilationCache(
                           bound.AsRef(), {arg_b.AsRef()}, {"b"}));
  EXPECT_EQ(kw_res.UnsafeAs<int32_t>(), 42);

  // Plain functor (DATA_SLICE) also works.
  ASSERT_OK_AND_ASSIGN(
      auto plain_res,
      CallBoundFunctorWithCompilationCache(
          arolla::TypedRef::FromValue(fn), {arg_a.AsRef(), arg_b.AsRef()}, {}));
  EXPECT_EQ(plain_res.UnsafeAs<int32_t>(), 42);
}

TEST(BoundFunctorTest, ZeroAndMultiplePrefixArgsWithMixedKwargs) {
  ASSERT_OK_AND_ASSIGN(auto input_container,
                       expr::InputContainer::Create("I"));
  ASSERT_OK_AND_ASSIGN(auto input_a, input_container.CreateInput("a"));
  ASSERT_OK_AND_ASSIGN(auto input_b, input_container.CreateInput("b"));
  ASSERT_OK_AND_ASSIGN(auto input_c, input_container.CreateInput("c"));
  ASSERT_OK_AND_ASSIGN(auto input_d, input_container.CreateInput("d"));
  ASSERT_OK_AND_ASSIGN(auto ab,
                       arolla::expr::CallOp("math.add", {input_a, input_b}));
  ASSERT_OK_AND_ASSIGN(auto abc,
                       arolla::expr::CallOp("math.add", {ab, input_c}));
  ASSERT_OK_AND_ASSIGN(auto abcd,
                       arolla::expr::CallOp("math.add", {abc, input_d}));
  ASSERT_OK_AND_ASSIGN(
      auto sig,
      Signature::Create({
          {.name = "a", .kind = Signature::Parameter::Kind::kPositionalOnly},
          {.name = "b", .kind = Signature::Parameter::Kind::kPositionalOnly},
          {.name = "c",
           .kind = Signature::Parameter::Kind::kPositionalOrKeyword},
          {.name = "d",
           .kind = Signature::Parameter::Kind::kPositionalOrKeyword},
      }));
  ASSERT_OK_AND_ASSIGN(auto koda_sig, CppSignatureToKodaSignature(sig));
  ASSERT_OK_AND_ASSIGN(
      auto fn,
      CreateFunctor(
          DataSlice::CreatePrimitive(arolla::expr::ExprQuote(std::move(abcd))),
          koda_sig, {}, {}));

  // 0 prefix args (1-tuple {DataSlice} with bound functor label).
  {
    arolla::TypedValue bound = MakeBoundFunctorValue(fn, {});
    auto a = arolla::TypedValue::FromValue(int32_t{1});
    auto b = arolla::TypedValue::FromValue(int64_t{2});
    auto c = arolla::TypedValue::FromValue(int32_t{3});
    auto d = arolla::TypedValue::FromValue(int64_t{4});
    ASSERT_OK_AND_ASSIGN(
        auto res, CallBoundFunctorWithCompilationCache(
                      bound.AsRef(),
                      {a.AsRef(), b.AsRef(), c.AsRef(), d.AsRef()}, {"d"}));
    EXPECT_EQ(res.UnsafeAs<int64_t>(), 10);
  }

  // Multiple prefix args of distinct QTypes + mixed positional & keyword args.
  {
    auto a = arolla::TypedValue::FromValue(int32_t{10});
    auto b = arolla::TypedValue::FromValue(int64_t{20});
    arolla::TypedValue bound =
        MakeBoundFunctorValue(fn, {a.AsRef(), b.AsRef()});
    auto c = arolla::TypedValue::FromValue(int32_t{3});
    auto d = arolla::TypedValue::FromValue(int64_t{4});
    ASSERT_OK_AND_ASSIGN(
        auto res, CallBoundFunctorWithCompilationCache(
                      bound.AsRef(), {c.AsRef(), d.AsRef()}, {"d"}));
    EXPECT_EQ(res.UnsafeAs<int64_t>(), 37);
  }
}

TEST(BoundFunctorTest, ErrorPropagation) {
  auto arg = arolla::TypedValue::FromValue(int32_t{1});

  // Invalid QType passed as fn.
  EXPECT_THAT(CallBoundFunctorWithCompilationCache(arg.AsRef(), {}, {}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  // Invalid (non-functor) DataSlice wrapped in bound functor.
  arolla::TypedValue invalid_fn = MakeBoundFunctorValue(
      DataSlice::CreatePrimitive(int32_t{42}), {arg.AsRef()});
  EXPECT_THAT(CallBoundFunctorWithCompilationCache(invalid_fn.AsRef(), {}, {}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  // Valid functor with args.size() < kwnames.size() must not bind prefix_args
  // as keyword arguments.
  ASSERT_OK_AND_ASSIGN(auto input_container,
                       expr::InputContainer::Create("I"));
  ASSERT_OK_AND_ASSIGN(auto input_a, input_container.CreateInput("a"));
  ASSERT_OK_AND_ASSIGN(
      auto sig,
      Signature::Create({
          {.name = "a",
           .kind = Signature::Parameter::Kind::kPositionalOrKeyword},
      }));
  ASSERT_OK_AND_ASSIGN(auto koda_sig, CppSignatureToKodaSignature(sig));
  ASSERT_OK_AND_ASSIGN(
      auto fn,
      CreateFunctor(DataSlice::CreatePrimitive(
                        arolla::expr::ExprQuote(std::move(input_a))),
                    koda_sig, {}, {}));
  arolla::TypedValue bound = MakeBoundFunctorValue(fn, {arg.AsRef()});
  EXPECT_THAT(CallBoundFunctorWithCompilationCache(bound.AsRef(), {}, {"a"}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  // Too many arguments.
  EXPECT_THAT(
      CallBoundFunctorWithCompilationCache(bound.AsRef(), {arg.AsRef()}, {}),
      StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST(BoundFunctorTest, GetBoundFunctorQType) {
  ASSERT_OK_AND_ASSIGN(arolla::QTypePtr empty_bound_qt,
                       GetBoundFunctorQType(arolla::MakeTupleQType({})));
  EXPECT_TRUE(IsBoundFunctorQType(empty_bound_qt));
  EXPECT_EQ(arolla::DecayDerivedQType(empty_bound_qt),
            arolla::MakeTupleQType({arolla::GetQType<DataSlice>()}));

  ASSERT_OK_AND_ASSIGN(
      arolla::QTypePtr one_arg_bound_qt,
      GetBoundFunctorQType(
          arolla::MakeTupleQType({arolla::GetQType<int32_t>()})));
  EXPECT_TRUE(IsBoundFunctorQType(one_arg_bound_qt));
  EXPECT_EQ(arolla::DecayDerivedQType(one_arg_bound_qt),
            arolla::MakeTupleQType(
                {arolla::GetQType<DataSlice>(), arolla::GetQType<int32_t>()}));

  EXPECT_THAT(GetBoundFunctorQType(arolla::GetNothingQType()),
              IsOkAndHolds(arolla::GetNothingQType()));
  EXPECT_THAT(GetBoundFunctorQType(arolla::GetQType<int32_t>()),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(GetBoundFunctorQType(nullptr),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

}  // namespace
}  // namespace koladata::functor
