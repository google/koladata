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
#include <string>
#include <vector>

#include "absl/base/nullability.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/types/span.h"
#include "arolla/derived_qtype/labeled_qtype.h"
#include "arolla/qtype/derived_qtype.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_value.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/functor/call.h"

namespace koladata::functor {

absl::StatusOr<arolla::QTypePtr> GetBoundFunctorQType(
    arolla::QTypePtr absl_nullable prefix_args_qtype) {
  if (prefix_args_qtype == arolla::GetNothingQType()) {
    return arolla::GetNothingQType();
  }
  if (prefix_args_qtype == nullptr ||
      !arolla::IsTupleQType(prefix_args_qtype)) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "expected a tuple QType, got %s",
        prefix_args_qtype == nullptr ? "nullptr" : prefix_args_qtype->name()));
  }
  const auto& prefix_fields = prefix_args_qtype->type_fields();
  std::vector<arolla::QTypePtr> field_qtypes;
  field_qtypes.reserve(1 + prefix_fields.size());
  field_qtypes.push_back(arolla::GetQType<DataSlice>());
  for (const auto& field : prefix_fields) {
    field_qtypes.push_back(field.GetType());
  }
  return arolla::GetLabeledQType(arolla::MakeTupleQType(field_qtypes),
                                 kBoundFunctorQTypeLabel);
}

bool IsBoundFunctorQType(arolla::QTypePtr absl_nullable qtype) {
  if (qtype == nullptr ||
      arolla::GetQTypeLabel(qtype) != kBoundFunctorQTypeLabel) {
    return false;
  }
  arolla::QTypePtr base_qtype = arolla::DecayDerivedQType(qtype);
  return arolla::IsTupleQType(base_qtype) &&
         !base_qtype->type_fields().empty() &&
         base_qtype->type_fields()[0].GetType() ==
             arolla::GetQType<DataSlice>();
}

bool IsFunctorOrBoundFunctorQType(arolla::QTypePtr absl_nullable qtype) {
  return qtype == arolla::GetQType<DataSlice>() || IsBoundFunctorQType(qtype);
}

absl::StatusOr<arolla::TypedValue> CallBoundFunctorWithCompilationCache(
    arolla::TypedRef fn, absl::Span<const arolla::TypedRef> args,
    absl::Span<const std::string> kwnames) {
  if (fn.GetType() == arolla::GetQType<DataSlice>()) {
    return CallFunctorWithCompilationCache(fn.UnsafeAs<DataSlice>(), args,
                                           kwnames);
  }
  if (!IsBoundFunctorQType(fn.GetType())) {
    return absl::InvalidArgumentError(
        absl::StrFormat("expected a functor or bound functor, got %s",
                        fn.GetType()->name()));
  }
  if (args.size() < kwnames.size()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "expected at least %d arguments for %d keyword names, got %d",
        kwnames.size(), kwnames.size(), args.size()));
  }
  const DataSlice& functor_ds = fn.GetField(0).UnsafeAs<DataSlice>();
  const int64_t num_fields = fn.GetFieldCount();
  if (num_fields == 1) {
    return CallFunctorWithCompilationCache(functor_ds, args, kwnames);
  }
  std::vector<arolla::TypedRef> full_args;
  full_args.reserve((num_fields - 1) + args.size());
  for (int64_t i = 1; i < num_fields; ++i) {
    full_args.push_back(fn.GetField(i));
  }
  full_args.insert(full_args.end(), args.begin(), args.end());
  return CallFunctorWithCompilationCache(functor_ds, full_args, kwnames);
}

}  // namespace koladata::functor
