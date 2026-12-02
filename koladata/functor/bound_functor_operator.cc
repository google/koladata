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
#include "koladata/functor/bound_functor_operator.h"

#include <cstdint>
#include <memory>

#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/types/span.h"
#include "arolla/memory/frame.h"
#include "arolla/qexpr/eval_context.h"
#include "arolla/qexpr/operators.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_slot.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/functor/bound_functor.h"
#include "koladata/functor_storage.h"
#include "koladata/internal/op_utils/qexpr.h"

namespace koladata::functor {
namespace {

class MakeBoundFunctorOperator : public arolla::QExprOperator {
 public:
  using QExprOperator::QExprOperator;

  absl::StatusOr<std::unique_ptr<arolla::BoundOperator>> DoBind(
      absl::Span<const arolla::TypedSlot> input_slots,
      arolla::TypedSlot output_slot) const final {
    return MakeBoundOperator(
        "koda_internal.functor.make_bound_functor",
        [fn_slot = input_slots[0].UnsafeToSlot<DataSlice>(),
         prefix_args_slot = input_slots[1],
         output_slot](arolla::EvaluationContext* /*ctx*/,
                      arolla::FramePtr frame) -> absl::Status {
          const DataSlice& fn = frame.Get(fn_slot);
          ASSIGN_OR_RETURN(bool is_functor, IsFunctor(fn));
          if (!is_functor) {
            return absl::InvalidArgumentError(
                "expected a functor, got a non-functor DataSlice");
          }
          frame.Set(output_slot.SubSlot(0).UnsafeToSlot<DataSlice>(), fn);
          for (int64_t i = 0; i < prefix_args_slot.SubSlotCount(); ++i) {
            RETURN_IF_ERROR(
                arolla::TypedRef::FromSlot(prefix_args_slot.SubSlot(i), frame)
                    .CopyToSlot(output_slot.SubSlot(i + 1), frame));
          }
          return absl::OkStatus();
        });
  }
};

}  // namespace

absl::StatusOr<arolla::OperatorPtr>
MakeBoundFunctorOperatorFamily::DoGetOperator(
    absl::Span<const arolla::QTypePtr> input_types,
    arolla::QTypePtr output_type) const {
  if (input_types.size() != 2) {
    return absl::InvalidArgumentError("requires exactly 2 arguments");
  }
  if (input_types[0] != arolla::GetQType<DataSlice>()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "expected DATA_SLICE, got %s", input_types[0]->name()));
  }
  if (!arolla::IsTupleQType(input_types[1])) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "expected a tuple for prefix_args, got %s", input_types[1]->name()));
  }
  ASSIGN_OR_RETURN(arolla::QTypePtr expected_output_type,
                   GetBoundFunctorQType(input_types[1]));
  return arolla::EnsureOutputQTypeMatches(
      std::make_shared<MakeBoundFunctorOperator>(input_types,
                                                 expected_output_type),
      input_types, output_type);
}

}  // namespace koladata::functor
