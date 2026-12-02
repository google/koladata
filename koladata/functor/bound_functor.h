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
#ifndef KOLADATA_FUNCTOR_BOUND_FUNCTOR_H_
#define KOLADATA_FUNCTOR_BOUND_FUNCTOR_H_

#include <string>

#include "absl/base/nullability.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_value.h"

namespace koladata::functor {

// Label used for the Arolla derived QType representing a functor with bound
// positional prefix arguments. The underlying base QType is a non-empty tuple
// whose first field is a DATA_SLICE (the functor), followed by the prefix
// arguments of arbitrary QTypes.
inline constexpr absl::string_view kBoundFunctorQTypeLabel =
    "koladata.functor.bound_functor";

// Returns the bound functor derived QType for a functor paired with the
// prefix arguments described by `prefix_args_qtype` (which must be a tuple
// QType, or `arolla::GetNothingQType()` which passes through as `NOTHING` for
// QType inference).
absl::StatusOr<arolla::QTypePtr> GetBoundFunctorQType(
    arolla::QTypePtr absl_nullable prefix_args_qtype);

// Returns true if `qtype` is a bound functor derived QType.
bool IsBoundFunctorQType(arolla::QTypePtr absl_nullable qtype);

// Returns true if `qtype` is either a DATA_SLICE (plain functor) or a bound
// functor derived QType.
bool IsFunctorOrBoundFunctorQType(arolla::QTypePtr absl_nullable qtype);

// Calls a plain functor (DATA_SLICE) or a bound functor derived QType using
// `CallFunctorWithCompilationCache`. For a bound functor, its bound positional
// prefix arguments are prepended to `args` without embedding them as expression
// literals.
absl::StatusOr<arolla::TypedValue> CallBoundFunctorWithCompilationCache(
    arolla::TypedRef fn, absl::Span<const arolla::TypedRef> args,
    absl::Span<const std::string> kwnames);

}  // namespace koladata::functor

#endif  // KOLADATA_FUNCTOR_BOUND_FUNCTOR_H_
