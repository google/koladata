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
#include <memory>

#include "arolla/memory/optional_value.h"
#include "arolla/qtype/qtype.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/functor/bind_operator.h"
#include "koladata/functor/bound_functor.h"
#include "koladata/functor/bound_functor_operator.h"
#include "koladata/functor/call_operator.h"
#include "koladata/functor/expr_fn_operator.h"
#include "koladata/functor/is_fn_operator.h"
#include "koladata/functor/map_operator.h"
#include "koladata/functor/while_operator.h"
#include "koladata/functor/with_assertion_operator.h"
#include "koladata/internal/op_utils/qexpr.h"

namespace koladata::functor {
namespace {

#define OPERATOR KODA_QEXPR_OPERATOR
#define OPERATOR_FAMILY KODA_QEXPR_OPERATOR_FAMILY

// go/keep-sorted start ignore_prefixes=OPERATOR,OPERATOR_FAMILY
OPERATOR_FAMILY("kd.assertion._with_assertion",
                std::make_unique<WithAssertionOperatorFamily>());
OPERATOR("kd.functor._if_select", IfSelect, "");
OPERATOR("kd.functor._maybe_call", MaybeCall);
OPERATOR_FAMILY("kd.functor._while", std::make_unique<WhileOperatorFamily>());
OPERATOR_FAMILY("kd.functor.bind", std::make_unique<BindOperatorFamily>());
OPERATOR_FAMILY("kd.functor.call", std::make_unique<CallOperatorFamily>());
OPERATOR_FAMILY("kd.functor.call_and_update_namedtuple",
                std::make_unique<CallAndUpdateNamedTupleOperatorFamily>());
OPERATOR_FAMILY("kd.functor.expr_fn", std::make_unique<ExprFnOperatorFamily>());
OPERATOR("kd.functor.has_fn", HasFn);
OPERATOR("kd.functor.is_fn", IsFn);
OPERATOR_FAMILY("kd.functor.map", std::make_unique<MapOperatorFamily>());
OPERATOR_FAMILY("kd.functor.map_reduce_update",
                std::make_unique<MapReduceUpdateOperatorFamily>());
OPERATOR("koda_internal.functor.get_bound_functor_qtype", GetBoundFunctorQType);
OPERATOR("koda_internal.functor.is_bound_functor_qtype",
         [](arolla::QTypePtr qtype) -> arolla::OptionalUnit {
           return arolla::OptionalUnit(IsBoundFunctorQType(qtype));
         });
OPERATOR_FAMILY("koda_internal.functor.make_bound_functor",
                std::make_unique<MakeBoundFunctorOperatorFamily>());
OPERATOR_FAMILY("koda_internal.functor.pack_as_literal",
                std::make_unique<PackAsLiteralOperatorFamily>());
// go/keep-sorted end

}  // namespace
}  // namespace koladata::functor
