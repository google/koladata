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
#include "koladata/functor/parallel/stream_while.h"

#include <optional>
#include <string>
#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status_matchers.h"
#include "absl/types/span.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/testing/matchers.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/util/unit.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/functor/parallel/eager_executor.h"
#include "koladata/functor/parallel/stream.h"
#include "koladata/internal/dtype.h"
#include "koladata/test_utils.h"

namespace koladata::functor::parallel {
namespace {

using ::absl_testing::IsOk;
using ::arolla::testing::QValueWith;
using ::testing::_;
using ::testing::ElementsAre;
using ::testing::Pointee;

// Note: More comprehensive tests are in
// py/koladata/operators/tests/koda_internal_parallel_stream_while_loop_returns_test.py
TEST(StreamWhileReturnsTest, Basic) {
  constexpr int kN = 5;
  StreamWhileFunctor condition_fn = [](absl::Span<const arolla::TypedRef> args,
                                       absl::Span<const std::string> kwnames) {
    EXPECT_THAT(args, ElementsAre(QValueWith<int>(_), QValueWith<float>(_)));
    EXPECT_THAT(kwnames, ElementsAre("n", "returns"));
    if (args[0].UnsafeAs<int>() < kN) {
      return arolla::TypedValue::FromValue(
          test::DataItem(arolla::kUnit, schema::kMask));
    } else {
      return arolla::TypedValue::FromValue(
          test::DataItem(std::nullopt, schema::kMask));
    }
  };
  StreamWhileFunctor body_fn = [](absl::Span<const arolla::TypedRef> args,
                                  absl::Span<const std::string> kwnames) {
    EXPECT_THAT(args, ElementsAre(QValueWith<int>(_), QValueWith<float>(_)));
    EXPECT_THAT(kwnames, ElementsAre("n", "returns"));
    return arolla::MakeNamedTuple(
        {
            "n",
            "returns",
        },
        {
            arolla::TypedRef::FromValue(args[0].UnsafeAs<int>() + 1),
            arolla::TypedRef::FromValue(args[1].UnsafeAs<float>() +
                                        args[0].UnsafeAs<int>()),
        });
  };
  ASSERT_OK_AND_ASSIGN(
      StreamPtr stream,
      StreamWhileReturns(
          GetEagerExecutor(), std::move(condition_fn), std::move(body_fn),
          arolla::TypedRef::FromValue(0.5f),
          arolla::MakeNamedTuple({"n"}, {arolla::TypedRef::FromValue(1)})
              ->AsRef()));
  EXPECT_EQ(stream->value_qtype(), arolla::GetQType<float>());
  auto reader = stream->MakeReader();
  EXPECT_THAT(reader->TryRead().item(),
              Pointee(QValueWith<float>(0.5 + 1 + 2 + 3 + 4)));
  EXPECT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));
}

// Note: More comprehensive tests are in
// py/koladata/operators/tests/koda_internal_parallel_stream_while_loop_yields_test.py
TEST(StreamWhileYieldsChainedTest, Basic) {
  constexpr int kN = 3;
  StreamWhileFunctor condition_fn = [](absl::Span<const arolla::TypedRef> args,
                                       absl::Span<const std::string> kwnames) {
    EXPECT_EQ(args.size(), 2);
    EXPECT_EQ(args[0].GetType(), arolla::GetQType<int>());
    EXPECT_EQ(args[1].GetType(), arolla::GetQType<float>());
    EXPECT_THAT(kwnames, ElementsAre("n", "acc"));
    if (args[0].UnsafeAs<int>() < kN) {
      return arolla::TypedValue::FromValue(
          test::DataItem(arolla::kUnit, schema::kMask));
    } else {
      return arolla::TypedValue::FromValue(
          test::DataItem(std::nullopt, schema::kMask));
    }
  };
  StreamWhileFunctor body_fn = [](absl::Span<const arolla::TypedRef> args,
                                  absl::Span<const std::string> kwnames) {
    EXPECT_THAT(args, ElementsAre(QValueWith<int>(_), QValueWith<float>(_)));
    EXPECT_THAT(kwnames, ElementsAre("n", "acc"));
    return arolla::MakeNamedTuple(
        {
            "n",
            "acc",
            "yields",
        },
        {
            arolla::TypedRef::FromValue(args[0].UnsafeAs<int>() + 1),
            arolla::TypedRef::FromValue(args[0].UnsafeAs<int>() +
                                        args[1].UnsafeAs<float>() + 1),
            args[1],
        });
  };
  ASSERT_OK_AND_ASSIGN(
      StreamPtr stream,
      StreamWhileYields(GetEagerExecutor(), std::move(condition_fn),
                        std::move(body_fn), "yields",
                        arolla::TypedRef::FromValue(-1.0f),
                        arolla::MakeNamedTuple(
                            {
                                "n",
                                "acc",
                            },
                            {
                                arolla::TypedRef::FromValue(0),
                                arolla::TypedRef::FromValue(0.5f),
                            })
                            ->AsRef()));
  EXPECT_EQ(stream->value_qtype(), arolla::GetQType<float>());
  auto reader = stream->MakeReader();
  EXPECT_THAT(reader->TryRead().item(),  // initial
              Pointee(QValueWith<float>(-1.0)));
  EXPECT_THAT(reader->TryRead().item(),  // n = 0
              Pointee(QValueWith<float>(0.5)));
  EXPECT_THAT(reader->TryRead().item(),  // n = 1
              Pointee(QValueWith<float>(1.5)));
  EXPECT_THAT(reader->TryRead().item(),  // n = 2
              Pointee(QValueWith<float>(3.5)));
  EXPECT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));  // n = 3
}

}  // namespace
}  // namespace koladata::functor::parallel
