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
#include "koladata/functor/cpp_function_bridge.h"

#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "absl/types/span.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/expr_operator_signature.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/testing/matchers.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/qtype/unspecified_qtype.h"
#include "arolla/serialization/encode.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/expr/expr_eval.h"
#include "koladata/expr/expr_operators.h"
#include "koladata/functor/call.h"
#include "koladata/functor/parallel/future.h"
#include "koladata/functor/parallel/future_qtype.h"
#include "koladata/functor/parallel/transform_config_registry.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/non_deterministic_token.h"
#include "koladata/internal/object_id.h"
#include "koladata/object_factories.h"
#include "koladata/test_utils.h"
#include "koladata/testing/matchers.h"

namespace koladata::functor {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::arolla::testing::QValueWith;
using ::koladata::testing::IsEquivalentTo;
using ::testing::Eq;
using ::testing::HasSubstr;
using ::testing::IsSupersetOf;
using ::testing::Property;

TEST(CppFunctionBridgeTest, CreateFunctorFromStdFunction) {
  ASSERT_OK_AND_ASSIGN(
      DataSlice functor,
      CreateFunctorFromStdFunction(
          [](absl::Span<const arolla::TypedRef> args)
              -> absl::StatusOr<arolla::TypedValue> {
            ASSIGN_OR_RETURN(DataSlice obj, args[0].As<DataSlice>());
            ASSIGN_OR_RETURN(DataSlice val, args[1].As<DataSlice>());
            ASSIGN_OR_RETURN(DataBagPtr db, args[2].As<DataBagPtr>());
            RETURN_IF_ERROR(obj.WithBag(db).SetAttr("a", val));
            return arolla::TypedValue::FromValue(db);
          },
          "my_functor", "obj, val, db", arolla::GetQType<DataBagPtr>()));
  auto db = DataBag::EmptyMutable();
  internal::DataItem obj_item(internal::AllocateSingleObject());
  internal::DataItem a_schema(schema::kInt32);
  ASSERT_OK_AND_ASSIGN(
      internal::DataItem obj_schema,
      db->GetMutableImpl()->CreateExplicitSchemaFromFields({"a"}, {a_schema}));
  ASSERT_OK_AND_ASSIGN(auto obj, DataSlice::Create(obj_item, obj_schema));
  auto val = DataSlice::CreatePrimitive(42);
  ASSERT_OK_AND_ASSIGN(
      arolla::TypedValue res_tv,
      CallFunctorWithCompilationCache(
          functor,
          {arolla::TypedRef::FromValue(obj), arolla::TypedRef::FromValue(val),
           arolla::TypedRef::FromValue(db)},
          {"obj", "val", "db"}));
  ASSERT_OK_AND_ASSIGN(DataBagPtr res_db, res_tv.As<DataBagPtr>());
  EXPECT_EQ(db, res_db);
  ASSERT_OK_AND_ASSIGN(DataSlice res_a, obj.WithBag(db).GetAttr("a"));
  ASSERT_TRUE(res_a.is_item());
  EXPECT_EQ(res_a.item(), internal::DataItem(42));
}

TEST(CppFunctionBridgeTest, CreateFunctorFromStdFunctionWithSignatureObject) {
  ASSERT_OK_AND_ASSIGN(
      auto signature,
      arolla::expr::ExprOperatorSignature::Make("obj, val, db"));
  ASSERT_OK_AND_ASSIGN(
      DataSlice functor,
      CreateFunctorFromStdFunction(
          [](absl::Span<const arolla::TypedRef> args)
              -> absl::StatusOr<arolla::TypedValue> {
            ASSIGN_OR_RETURN(DataSlice obj, args[0].As<DataSlice>());
            ASSIGN_OR_RETURN(DataSlice val, args[1].As<DataSlice>());
            ASSIGN_OR_RETURN(DataBagPtr db, args[2].As<DataBagPtr>());
            RETURN_IF_ERROR(obj.WithBag(db).SetAttr("a", val));
            return arolla::TypedValue::FromValue(db);
          },
          "my_functor_with_sig", std::move(signature),
          arolla::GetQType<DataBagPtr>()));
  auto db = DataBag::EmptyMutable();
  internal::DataItem obj_item(internal::AllocateSingleObject());
  internal::DataItem a_schema(schema::kInt32);
  ASSERT_OK_AND_ASSIGN(
      internal::DataItem obj_schema,
      db->GetMutableImpl()->CreateExplicitSchemaFromFields({"a"}, {a_schema}));
  ASSERT_OK_AND_ASSIGN(auto obj, DataSlice::Create(obj_item, obj_schema));
  auto val = DataSlice::CreatePrimitive(42);
  ASSERT_OK_AND_ASSIGN(
      arolla::TypedValue res_tv,
      CallFunctorWithCompilationCache(
          functor,
          {arolla::TypedRef::FromValue(obj), arolla::TypedRef::FromValue(val),
           arolla::TypedRef::FromValue(db)},
          {"obj", "val", "db"}));
  ASSERT_OK_AND_ASSIGN(DataBagPtr res_db, res_tv.As<DataBagPtr>());
  EXPECT_EQ(db, res_db);
  ASSERT_OK_AND_ASSIGN(DataSlice res_a, obj.WithBag(db).GetAttr("a"));
  ASSERT_TRUE(res_a.is_item());
  EXPECT_EQ(res_a.item(), internal::DataItem(42));
}

TEST(CppFunctionBridgeTest, CreateFunctorFromFunction) {
  ASSERT_OK_AND_ASSIGN(
      DataSlice functor,
      CreateFunctorFromFunction(
          [](const DataSlice& obj, const DataSlice& val,
             const DataBagPtr& db) -> absl::StatusOr<DataSlice> {
            auto res_obj = obj.WithBag(db);
            RETURN_IF_ERROR(res_obj.SetAttr("a", val));
            return res_obj;
          },
          "my_functor", "obj, val, db"));
  auto db = DataBag::EmptyMutable();
  internal::DataItem obj_item(internal::AllocateSingleObject());
  internal::DataItem a_schema(schema::kInt32);
  ASSERT_OK_AND_ASSIGN(
      internal::DataItem obj_schema,
      db->GetMutableImpl()->CreateExplicitSchemaFromFields({"a"}, {a_schema}));
  ASSERT_OK_AND_ASSIGN(auto obj, DataSlice::Create(obj_item, obj_schema));
  auto val = DataSlice::CreatePrimitive(42);
  ASSERT_OK_AND_ASSIGN(
      arolla::TypedValue res_tv,
      CallFunctorWithCompilationCache(
          functor,
          {arolla::TypedRef::FromValue(obj), arolla::TypedRef::FromValue(val),
           arolla::TypedRef::FromValue(db)},
          {"obj", "val", "db"}));
  ASSERT_OK_AND_ASSIGN(DataSlice res, res_tv.As<DataSlice>());
  ASSERT_OK_AND_ASSIGN(DataSlice res_a, res.GetAttr("a"));
  ASSERT_TRUE(res_a.is_item());
  EXPECT_EQ(res_a.item(), internal::DataItem(42));
}

TEST(CppFunctionBridgeTest, CreateFunctorFromFunctionDynamicOutputQType) {
  ASSERT_OK_AND_ASSIGN(
      DataSlice functor,
      CreateFunctorFromStdFunction(
          [](absl::Span<const arolla::TypedRef> args)
              -> absl::StatusOr<arolla::TypedValue> {
            // Note that the real implementation should return an error if args
            // is empty.
            return arolla::TypedValue(args[0]);
          },
          "propagate_x", "x, y",
          [](absl::Span<const arolla::QType* const> input_qtypes) {
            // Note that the real implementation should return nullptr if args
            // is empty.
            return input_qtypes[0];
          }));

  auto db = DataBag::EmptyMutable();
  auto x = test::DataSlice<int>({1, 2, 3});
  EXPECT_THAT(CallFunctorWithCompilationCache(functor,
                                              {arolla::TypedRef::FromValue(db),
                                               arolla::TypedRef::FromValue(x)},
                                              {}),
              IsOkAndHolds(QValueWith<DataBagPtr>(Eq(db))));
  EXPECT_THAT(CallFunctorWithCompilationCache(functor,
                                              {arolla::TypedRef::FromValue(x),
                                               arolla::TypedRef::FromValue(db)},
                                              {}),
              IsOkAndHolds(QValueWith<DataSlice>(IsEquivalentTo(x))));
}

TEST(CppFunctionBridgeTest, CreateFunctorFromFunctionWithSignatureObject) {
  ASSERT_OK_AND_ASSIGN(
      auto signature,
      arolla::expr::ExprOperatorSignature::Make("obj, val, db"));
  ASSERT_OK_AND_ASSIGN(
      DataSlice functor,
      CreateFunctorFromFunction(
          [](const DataSlice& obj, const DataSlice& val,
             const DataBagPtr& db) -> absl::StatusOr<DataSlice> {
            auto res_obj = obj.WithBag(db);
            RETURN_IF_ERROR(res_obj.SetAttr("a", val));
            return res_obj;
          },
          "my_functor_with_sig", std::move(signature)));
  auto db = DataBag::EmptyMutable();
  internal::DataItem obj_item(internal::AllocateSingleObject());
  internal::DataItem a_schema(schema::kInt32);
  ASSERT_OK_AND_ASSIGN(
      internal::DataItem obj_schema,
      db->GetMutableImpl()->CreateExplicitSchemaFromFields({"a"}, {a_schema}));
  ASSERT_OK_AND_ASSIGN(auto obj, DataSlice::Create(obj_item, obj_schema));
  auto val = DataSlice::CreatePrimitive(42);
  ASSERT_OK_AND_ASSIGN(
      arolla::TypedValue res_tv,
      CallFunctorWithCompilationCache(
          functor,
          {arolla::TypedRef::FromValue(obj), arolla::TypedRef::FromValue(val),
           arolla::TypedRef::FromValue(db)},
          {"obj", "val", "db"}));
  ASSERT_OK_AND_ASSIGN(DataSlice res, res_tv.As<DataSlice>());
  ASSERT_OK_AND_ASSIGN(DataSlice res_a, res.GetAttr("a"));
  ASSERT_TRUE(res_a.is_item());
  EXPECT_EQ(res_a.item(), internal::DataItem(42));
}

TEST(CppFunctionBridgeTest, DefaultValues) {
  ASSERT_OK_AND_ASSIGN(
      auto signature,
      arolla::expr::ExprOperatorSignature::Make(
          "x, y=",
          {arolla::TypedValue::FromValue(DataSlice::CreatePrimitive(1))}));
  ASSERT_OK_AND_ASSIGN(DataSlice functor,
                       CreateFunctorFromFunction(
                           [](const DataSlice& x,
                              const DataSlice& y) -> absl::StatusOr<DataSlice> {
                             return DataSlice::CreatePrimitive(
                                 x.item().value<int>() + y.item().value<int>());
                           },
                           "my_add", std::move(signature)));
  EXPECT_THAT(
      CallFunctorWithCompilationCache(
          functor,
          {arolla::TypedRef::FromValue(DataSlice::CreatePrimitive(10))}, {"x"}),
      IsOkAndHolds(QValueWith<DataSlice>(
          IsEquivalentTo(DataSlice::CreatePrimitive(11)))));
  EXPECT_THAT(CallFunctorWithCompilationCache(
                  functor,
                  {arolla::TypedRef::FromValue(DataSlice::CreatePrimitive(10)),
                   arolla::TypedRef::FromValue(DataSlice::CreatePrimitive(5))},
                  {"x", "y"}),
              IsOkAndHolds(QValueWith<DataSlice>(
                  IsEquivalentTo(DataSlice::CreatePrimitive(15)))));
}

TEST(CppFunctionBridgeTest, DefaultValuesWithBag) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds,
      EntityCreator::FromAttrs(db, {"a"}, {DataSlice::CreatePrimitive(57)}));
  ASSERT_OK_AND_ASSIGN(auto signature,
                       arolla::expr::ExprOperatorSignature::Make(
                           "x=", {arolla::TypedValue::FromValue(ds)}));
  ASSERT_OK_AND_ASSIGN(
      DataSlice functor,
      CreateFunctorFromFunction(
          [](const DataSlice& x) -> absl::StatusOr<DataSlice> { return x; },
          "identity_with_default", std::move(signature)));

  {
    auto arg_db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto arg_ds,
        EntityCreator::FromAttrs(db, {"b"}, {DataSlice::CreatePrimitive(57)}));
    // No change in the bag when the default value is not used.
    EXPECT_THAT(
        CallFunctorWithCompilationCache(
            functor, {arolla::TypedRef::FromValue(arg_ds)}, {"x"}),
        IsOkAndHolds(QValueWith<DataSlice>(Property(&DataSlice::GetBag, db))));
  }
  // But when the default value is used, the result is coming from the functor's
  // data bag.
  EXPECT_THAT(CallFunctorWithCompilationCache(functor, {}, {}),
              IsOkAndHolds(QValueWith<DataSlice>(
                  Property(&DataSlice::GetBag, functor.GetBag()))));
}

TEST(CppFunctionBridgeTest, UnsupportedSignatures) {
  {
    ASSERT_OK_AND_ASSIGN(
        auto signature,
        arolla::expr::ExprOperatorSignature::Make(
            "x, y=", {arolla::TypedValue::FromValue(
                         test::DataSlice<float>({57.0f, 58.0f, 59.0f}))}));
    EXPECT_THAT(CreateFunctorFromFunction(
                    [](const DataSlice& x,
                       const DataSlice& y) -> absl::StatusOr<DataSlice> {
                      return DataSlice::CreatePrimitive(x.item().value<int>() +
                                                        y.item().value<int>());
                    },
                    "my_add", std::move(signature)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "default value for parameter [y] must be a data item, "
                         "but has rank 1"));
  }
  {
    ASSERT_OK_AND_ASSIGN(auto signature,
                         arolla::expr::ExprOperatorSignature::Make(
                             "x, y=", {arolla::TypedValue::FromValue(57)}));
    EXPECT_THAT(
        CreateFunctorFromFunction(
            [](const DataSlice& x,
               const DataSlice& y) -> absl::StatusOr<DataSlice> {
              return DataSlice::CreatePrimitive(x.item().value<int>() +
                                                y.item().value<int>());
            },
            "my_add", std::move(signature)),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 "only DataItem default argument values are supported"));
  }
  {
    ASSERT_OK_AND_ASSIGN(auto signature,
                         arolla::expr::ExprOperatorSignature::Make("x, *y"));
    EXPECT_THAT(CreateFunctorFromFunction(
                    [](const DataSlice& x,
                       const DataSlice& y) -> absl::StatusOr<DataSlice> {
                      return DataSlice::CreatePrimitive(x.item().value<int>() +
                                                        y.item().value<int>());
                    },
                    "my_add", std::move(signature)),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "only positionalOrKeyword arguments supported"));
  }
}

TEST(CppFunctionBridgeTest, FunctorNotSerializable) {
  ASSERT_OK_AND_ASSIGN(
      DataSlice functor,
      CreateFunctorFromFunction(
          [](const DataSlice& obj, const DataSlice& val,
             const DataBagPtr& db) -> absl::StatusOr<DataSlice> {
            auto res_obj = obj.WithBag(db);
            RETURN_IF_ERROR(res_obj.SetAttr("a", val));
            return res_obj;
          },
          "my_functor", "obj, val, db"));
  EXPECT_THAT(
      arolla::serialization::Encode({arolla::TypedValue::FromValue(functor)},
                                    {}),
      StatusIs(absl::StatusCode::kUnimplemented,
               HasSubstr("does not support serialization of EXPR_OPERATOR: "
                         "<Operator with name='my_functor'")));
}

TEST(CppFunctionBridgeTest, IntegrationTestWithParallelTransform) {
  ASSERT_OK_AND_ASSIGN(DataSlice functor,
                       CreateFunctorFromFunction(
                           [](const DataSlice& x) -> DataSlice { return x; },
                           "my_functor", "x"));
  auto functor_expr = arolla::expr::Literal(functor);
  auto executor_expr =
      arolla::expr::CallOp("koda_internal.parallel.get_eager_executor", {});
  ASSERT_OK_AND_ASSIGN(auto config,
                       parallel::GetDefaultParallelTransformConfig());
  auto execution_context_expr =
      koladata::expr::MakeLiteral(arolla::TypedValue::FromValue(config));
  auto unspecified_expr = arolla::expr::Literal(arolla::GetUnspecifiedQValue());
  auto input_value_expr = arolla::expr::Literal(DataSlice::CreatePrimitive(1));
  auto args_expr = arolla::expr::CallOp(
      "kd.tuple", {std::move(executor_expr),
                   arolla::expr::CallOp("koda_internal.parallel.as_future",
                                        {std::move(input_value_expr)})});
  auto kwargs_expr = arolla::expr::Literal(arolla::MakeEmptyNamedTuple());
  auto non_deterministic_token_expr =
      arolla::expr::Literal(internal::NonDeterministicToken());
  auto [future_slice, future_slice_writer] =
      parallel::MakeFuture(arolla::GetQType<DataSlice>());
  std::move(future_slice_writer)
      .SetValue(arolla::TypedValue::FromValue(DataSlice::CreatePrimitive(2)));
  auto future_slice_expr = arolla::expr::Literal(
      parallel::MakeFutureQValue(std::move(future_slice)));
  ASSERT_OK_AND_ASSIGN(auto transform_expr,
                       arolla::expr::CallOp("koda_internal.parallel.transform",
                                            {std::move(execution_context_expr),
                                             std::move(functor_expr)}));
  ASSERT_OK_AND_ASSIGN(
      auto call_expr,
      arolla::expr::CallOp(
          "kd.call", {std::move(transform_expr), std::move(args_expr),
                      /*return_type_as=*/future_slice_expr,
                      std::move(kwargs_expr), non_deterministic_token_expr}));
  ASSERT_OK_AND_ASSIGN(auto res,
                       expr::EvalExprWithCompilationCache(call_expr, {}, {}));
  ASSERT_OK_AND_ASSIGN(parallel::FuturePtr res_future,
                       res.As<parallel::FuturePtr>());
  EXPECT_THAT(res_future->GetValueForTesting(),
              IsOkAndHolds(QValueWith<DataSlice>(
                  IsEquivalentTo(DataSlice::CreatePrimitive(1)))));
}

}  // namespace
}  // namespace koladata::functor
