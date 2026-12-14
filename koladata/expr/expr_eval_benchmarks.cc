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
#include <cstdint>
#include <string>
#include <vector>

#include "benchmark/benchmark.h"
#include "absl/log/check.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "arolla/expr/expr.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/util/init_arolla.h"
#include "arolla/util/text.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"  // IWYU pragma: keep
#include "koladata/expr/expr_eval.h"
#include "koladata/object_factories.h"
#include "koladata/test_utils.h"

namespace koladata::expr {
namespace {

using ::arolla::Text;
using ::arolla::expr::CallOp;
using ::arolla::expr::Literal;

void BM_EvalExprCompile(benchmark::State& state) {
  arolla::InitArolla();
  const int64_t num_ops = state.range(0);
  auto x_input =
      CallOp("koda_internal.input", {Literal(Text("I")), Literal(Text("x"))})
          .value();
  auto expr = x_input;
  for (int64_t i = 0; i < num_ops; ++i) {
    expr = CallOp("math.add", {expr, x_input}).value();
  }
  auto x_val = arolla::TypedValue::FromValue(int32_t{1});

  // Warm up one-time operator/registry initialization.
  CHECK_OK(EvalExprWithCompilationCache(expr, {{"x", x_val.AsRef()}}, {}));

  for (auto _ : state) {
    state.PauseTiming();
    ClearCompilationCache();
    state.ResumeTiming();
    auto res =
        EvalExprWithCompilationCache(expr, {{"x", x_val.AsRef()}}, {}).value();
    benchmark::DoNotOptimize(res);
  }
}

BENCHMARK(BM_EvalExprCompile)->Arg(1)->Arg(10)->Arg(100);

void BM_EvalExprCompileWithDataBag(benchmark::State& state) {
  arolla::InitArolla();
  const int64_t num_attrs = state.range(0);
  auto db = DataBag::EmptyMutable();
  std::vector<std::string> attr_names_storage;
  attr_names_storage.reserve(num_attrs);
  std::vector<absl::string_view> attr_names;
  attr_names.reserve(num_attrs);
  std::vector<DataSlice> attr_values;
  attr_values.reserve(num_attrs);
  for (int64_t i = 0; i < num_attrs; ++i) {
    attr_names_storage.push_back(absl::StrCat("a", i));
    attr_names.push_back(attr_names_storage.back());
    attr_values.push_back(test::DataItem(Text("value")));
  }
  DataSlice obj = EntityCreator::FromAttrs(db, attr_names, attr_values)
                      .value()
                      .WithBag(db->Freeze());

  auto x_input =
      CallOp("koda_internal.input", {Literal(Text("I")), Literal(Text("x"))})
          .value();
  auto expr = CallOp("core.make_tuple", {Literal(obj), x_input}).value();
  auto x_val = arolla::TypedValue::FromValue(int32_t{1});

  // Warm up one-time operator/registry initialization.
  CHECK_OK(EvalExprWithCompilationCache(expr, {{"x", x_val.AsRef()}}, {}));

  for (auto _ : state) {
    state.PauseTiming();
    ClearCompilationCache();
    state.ResumeTiming();
    auto res =
        EvalExprWithCompilationCache(expr, {{"x", x_val.AsRef()}}, {}).value();
    benchmark::DoNotOptimize(res);
  }
}

BENCHMARK(BM_EvalExprCompileWithDataBag)->Arg(1)->Arg(100)->Arg(1000);

}  // namespace
}  // namespace koladata::expr
