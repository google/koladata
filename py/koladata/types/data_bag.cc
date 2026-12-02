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
#include "py/koladata/types/data_bag.h"

#include <Python.h>

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/no_destructor.h"
#include "absl/base/nullability.h"
#include "absl/functional/function_ref.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/qtype/unspecified_qtype.h"
#include "arolla/util/refcount_ptr.h"
#include "arolla/util/unit.h"
#include "koladata/adoption_utils.h"
#include "koladata/data_bag.h"
#include "koladata/data_bag_comparison.h"
#include "koladata/data_bag_repr.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/error_repr_utils.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/dtype.h"
#include "koladata/object_factories.h"
#include "koladata/operators/objs.h"
#include "koladata/operators/schema.h"
#include "koladata/proto/from_proto.h"
#include "google/protobuf/message.h"
#include "py/arolla/abc/py_qvalue.h"
#include "py/arolla/abc/py_qvalue_specialization.h"
#include "py/arolla/py_utils/py_utils.h"
#include "py/koladata/base/boxing.h"
#include "py/koladata/base/py_args.h"
#include "py/koladata/base/py_proto_utils.h"
#include "py/koladata/base/py_utils.h"
#include "py/koladata/base/pybind11_protobuf_wrapper.h"
#include "py/koladata/base/wrap_utils.h"

namespace koladata::python {
namespace {

// Mode of DataBag factory function.
// * kWithBag: DataBag is passed as the first argument.
// * kNoBag: CLS is passed as the first argument.
enum class DataBagFactoryMode {
  kWithBag,
  kNoBag,
};

// Type of the first argument of DataBag factory function.
template <DataBagFactoryMode kMode>
using SelfOrClsType = std::conditional_t<kMode == DataBagFactoryMode::kWithBag,
                                         PyObject*, PyTypeObject*>;

DataSlice AsMask(bool b) {
  auto ds = DataSlice::Create(
      b ? internal::DataItem(arolla::kUnit) : internal::DataItem(),
      internal::DataItem(schema::kMask));
  CHECK_OK(ds);
  return *std::move(ds);
}

PyObject* absl_nullable PyDataBag_is_mutable(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  const DataBagPtr& db = UnsafeDataBagPtr(self);
  return WrapPyDataSlice(AsMask(db->IsMutable()));
}

// classmethod
PyObject* absl_nullable PyDataBag_empty(PyTypeObject* cls, PyObject*) {
  arolla::python::DCheckPyGIL();
  return arolla::python::MakePyQValue(
      PyDataBag_Type(), arolla::TypedValue::FromValue(DataBag::Empty()));
}

// classmethod
PyObject* absl_nullable PyDataBag_empty_mutable(PyTypeObject* cls, PyObject*) {
  arolla::python::DCheckPyGIL();
  return arolla::python::MakePyQValue(
      PyDataBag_Type(), arolla::TypedValue::FromValue(DataBag::EmptyMutable()));
}

absl::StatusOr<std::optional<DataSlice>>
ParseSchemaArgWithStringToNamedSchemaConversion(
    const FastcallArgParser::Args& args, absl::string_view arg_name) {
  // args.pos_kw_values[arg_pos] is "arg_name" optional positional-keyword
  // argument.
  auto arg_it = args.kw_only_args.find(arg_name);
  if (arg_it == args.kw_only_args.end() || arg_it->second == Py_None) {
    return std::nullopt;
  }
  // We do no adoption here because we're getting a string or the input
  // is already a DataSlice which we receive unchanged.
  ASSIGN_OR_RETURN(auto schema_slice,
                   DataSliceFromPyValueNoAdoption(arg_it->second));
  return ops::InternalMaybeNamedSchema(schema_slice);
}

// Deduce List Item Schema to be passed to boxing.cc logic.
absl::StatusOr<std::optional<DataSlice>> ListItemSchemaForBoxing(
    const std::optional<DataSlice>& item_schema,
    const std::optional<DataSlice>& schema) {
  std::optional<DataSlice> item_schema_for_boxing;
  if (item_schema.has_value()) {
    RETURN_IF_ERROR(item_schema->VerifyIsSchema());
    item_schema_for_boxing = item_schema;
  } else if (schema.has_value()) {
    ASSIGN_OR_RETURN(item_schema_for_boxing, ops::GetItemSchema(*schema));
  }
  // NOTE: We only pass OBJECT schemas as the 3rd parameter, so that we do
  // not trigger the (explicit) casting logic in boxing.cc, and leave casting
  // to object_factories.cc which has more constrained (implicit) casting
  // logic and better error messages.
  if (item_schema_for_boxing.has_value() &&
      !item_schema_for_boxing->item().is_object_schema()) {
    item_schema_for_boxing = std::nullopt;
  }
  return item_schema_for_boxing;
}

// Helper factory functors to adapt interface of EntityCreator / ObjectCreator
// to ProcessObjectCreation:
// * EntityCreatorHelper
// * ObjectCreatorHelper
//
// They invoke UniversalConverter or create Entity / Object from **kwargs.
struct EntityCreatorHelper {
  [[maybe_unused]] static constexpr absl::string_view kKodaName = "entity";

  static absl::StatusOr<DataSlice> FromAttributes(
      const std::vector<absl::string_view>& attr_names,
      const std::vector<DataSlice>& values,
      const std::optional<DataSlice>& schema_arg, bool overwrite_schema,
      const std::optional<DataSlice>& itemid, const DataBagPtr& db) {
    // Add `db` to each DataSlice value to avoid double adoption work.
    auto adopted_values = ManyWithBag(values, db);
    return EntityCreator::FromAttrs(db, attr_names, adopted_values, schema_arg,
                                    overwrite_schema, itemid);
  }

  static absl::StatusOr<DataSlice> Shaped(
      DataSlice::JaggedShape shape,
      absl::Span<const absl::string_view> attr_names,
      absl::Span<const DataSlice> values,
      const std::optional<DataSlice>& schema_arg, bool overwrite_schema,
      const std::optional<DataSlice>& itemid, const DataBagPtr& db) {
    // Add `db` to each DataSlice value to avoid double adoption work.
    auto adopted_values = ManyWithBag(values, db);
    return EntityCreator::Shaped(db, std::move(shape), attr_names,
                                 adopted_values, schema_arg, overwrite_schema,
                                 itemid);
  }

  static absl::StatusOr<DataSlice> Like(
      const DataSlice& shape_and_mask_from,
      absl::Span<const absl::string_view> attr_names,
      absl::Span<const DataSlice> values,
      const std::optional<DataSlice>& schema_arg, bool overwrite_schema,
      const std::optional<DataSlice>& itemid, const DataBagPtr& db) {
    // Add `db` to each DataSlice value to avoid double adoption work.
    auto adopted_values = ManyWithBag(values, db);
    return EntityCreator::Like(db, shape_and_mask_from, attr_names,
                               adopted_values, schema_arg, overwrite_schema,
                               itemid);
  }
};

struct ObjectCreatorHelper {
  [[maybe_unused]] static constexpr absl::string_view kKodaName = "object";

  static absl::StatusOr<DataSlice> FromAttributes(
      const std::vector<absl::string_view>& attr_names,
      const std::vector<DataSlice>& values,
      const std::optional<DataSlice>& schema_arg, bool overwrite_schema,
      const std::optional<DataSlice>& itemid, const DataBagPtr& db) {
    // Given that "schema" is not listed as a positional-keyword argument, it
    // will never be passed here. However, attr_names can contain "schema"
    // argument and will cause an Error to be returned.
    DCHECK(!schema_arg) << "guaranteed by FastcallArgParser set-up";
    DCHECK(!overwrite_schema) << "unused and not filled";
    RETURN_IF_ERROR(ops::VerifyNoSchemaArg(attr_names));
    // Add `db` to each DataSlice value to avoid double adoption work.
    auto adopted_values = ManyWithBag(values, db);
    return ObjectCreator::FromAttrs(db, attr_names, adopted_values, itemid);
  }

  static absl::StatusOr<DataSlice> Shaped(
      DataSlice::JaggedShape shape,
      absl::Span<const absl::string_view> attr_names,
      absl::Span<const DataSlice> values,
      const std::optional<DataSlice>& schema_arg, bool overwrite_schema,
      const std::optional<DataSlice>& itemid, const DataBagPtr& db) {
    // Given that "schema" is not listed as a positional-keyword argument, it
    // will never be passed here. However, attr_names can contain "schema"
    // argument and will cause an Error to be returned.
    DCHECK(!schema_arg) << "guaranteed by FastcallArgParser set-up";
    DCHECK(!overwrite_schema) << "unused and not filled";
    RETURN_IF_ERROR(ops::VerifyNoSchemaArg(attr_names));
    // Add `db` to each DataSlice value to avoid double adoption work.
    auto adopted_values = ManyWithBag(values, db);
    return ObjectCreator::Shaped(db, std::move(shape), attr_names, values,
                                 itemid);
  }

  static absl::StatusOr<DataSlice> Like(
      const DataSlice& shape_and_mask_from,
      absl::Span<const absl::string_view> attr_names,
      absl::Span<const DataSlice> values,
      const std::optional<DataSlice>& schema_arg, bool overwrite_schema,
      const std::optional<DataSlice>& itemid, const DataBagPtr& db) {
    // Given that "schema" is not listed as a positional-keyword argument, it
    // will never be passed here. However, attr_names can contain "schema"
    // argument and will cause an Error to be returned.
    DCHECK(!schema_arg) << "guaranteed by FastcallArgParser set-up";
    DCHECK(!overwrite_schema) << "unused and not filled";
    RETURN_IF_ERROR(ops::VerifyNoSchemaArg(attr_names));
    // Add `db` to each DataSlice value to avoid double adoption work.
    auto adopted_values = ManyWithBag(values, db);
    return ObjectCreator::Like(db, shape_and_mask_from, attr_names, values,
                               itemid);
  }

  static absl::StatusOr<DataSlice> FromPyObject(PyObject* py_obj,
                                                const DataBagPtr& db) {
    if (arolla::python::IsPyQValueInstance(py_obj)) {
      const auto& typed_value = arolla::python::UnsafeUnwrapPyQValue(py_obj);
      if (typed_value.GetType() == arolla::GetQType<DataSlice>()) {
        arolla::python::ReleasePyGIL guard;
        const DataSlice& res = typed_value.UnsafeAs<DataSlice>();
        return ObjectCreator::ConvertWithAdoption(db, res);
      } else {
        return absl::InvalidArgumentError(absl::StrFormat(
            "only DataSlice QValues are supported as objects; got: %s.",
            typed_value.GetType()->name()));
      }
    }
    ASSIGN_OR_RETURN(DataSlice schema,
                     DataSlice::Create(internal::DataItem(schema::kObject),
                                       internal::DataItem(schema::kSchema)));
    ASSIGN_OR_RETURN(auto res, DataItemFromPyValue(py_obj, std::move(schema)));
    arolla::python::ReleasePyGIL guard;
    return ObjectCreator::ConvertWithAdoption(db, res);
  }
};

// Returns true if `py_obj` is provided and not arolla.unspecified().
bool FirstArgProvided(PyObject* py_obj) {
  if (py_obj == nullptr) {
    return false;
  }
  if (!arolla::python::IsPyQValueInstance(py_obj)) {
    return true;
  }
  const auto& typed_value = arolla::python::UnsafeUnwrapPyQValue(py_obj);
  return typed_value.GetType() != arolla::GetUnspecifiedQType();
}

// Helper function that processes arguments for Entity / Object creators and
// dispatches to different implementation depending on the presence of those
// arguments.
template <class FactoryHelperT>
PyObject* absl_nullable ProcessObjectCreation(
    const DataBagPtr& db, const FastcallArgParser::Args& args,
    absl::FunctionRef<PyObject*(DataSlice&&)> on_result) {
  ASSIGN_OR_RETURN(
      std::optional<DataSlice> schema_arg,
      ParseSchemaArgWithStringToNamedSchemaConversion(args, "schema"),
      arolla::python::SetPyErrFromStatus(_));
  bool overwrite_schema = false;
  if (!ParseBoolArg(args, "overwrite_schema", overwrite_schema)) {
    return nullptr;
  }
  std::optional<DataSlice> itemid;
  if (!ParseDataSliceArg(args, "itemid", itemid)) {
    return nullptr;
  }
  std::optional<DataSlice> res;
  // This can happen only for kd.obj.
  if (!args.pos_only_args.empty() && FirstArgProvided(args.pos_only_args[0])) {
    if (!args.kw_values.empty()) {
      PyErr_SetString(PyExc_TypeError,
                      "cannot set extra attributes when converting to object");
      return nullptr;
    }
    if (itemid.has_value()) {
      PyErr_SetString(PyExc_TypeError,
                      "cannot use itemid when casting to object");
      return nullptr;
    }
    constexpr bool is_object_creator =
        (std::is_same_v<FactoryHelperT, ObjectCreatorHelper>);
    DCHECK(is_object_creator);
    ASSIGN_OR_RETURN(
        res, ObjectCreatorHelper::FromPyObject(args.pos_only_args[0], db),
        arolla::python::SetPyErrFromStatus(_));
  } else {
    AdoptionQueue adoption_queue;
    ASSIGN_OR_RETURN(
        std::vector<DataSlice> values,
        ConvertArgsToDataSlices(db, args.kw_values, adoption_queue),
        arolla::python::SetPyErrFromStatus(_));
    // Because `EntityCreator` relies on accurate databags of attrs for error
    // messages, and because `EntityCreatorHelper` strips attr databags to avoid
    // double adoption, we need to do adoption before calling the helper to have
    // accurate databags for error messages.
    RETURN_IF_ERROR(
        ((void)arolla::python::ReleasePyGIL(), adoption_queue.AdoptInto(*db)))
        .With([&](const absl::Status& status) {
          return arolla::python::SetPyErrFromStatus(
              CreateItemCreationError(status, schema_arg));
        });
    ASSIGN_OR_RETURN(
        res,
        FactoryHelperT::FromAttributes(args.kw_names, values, schema_arg,
                                       overwrite_schema, itemid, db),
        arolla::python::SetPyErrFromStatus(
            CreateItemCreationError(_, schema_arg)));
  }
  return on_result(*std::move(res));
}

// Returns a DataSlice that represents an entity with the given DataBag
// associated with it.
//
// For single argument `arg`, a new Entity is created for it, e.g. converting a
// Python dictionary or list to Koda Entity.
//
// `kwargs` are traversed and key-value pairs are extracted and added as
// attributes of the newly created entity.
// If kMode is kNoBag the function should be used as classmethod and resulting
// DataSlice is IsWhole and DataBag is frozen.
template <DataBagFactoryMode kMode>
PyObject* absl_nullable PyDataBag_new_factory(SelfOrClsType<kMode> self,
                                              PyObject* const* py_args,
                                              Py_ssize_t nargs,
                                              PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(FastcallArgParser(
      /*pos_only_n=*/0, /*optional_positional_only=*/false,
      /*parse_kwargs=*/true, {"schema", "overwrite_schema", "itemid"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  if constexpr (kMode == DataBagFactoryMode::kWithBag) {
    return ProcessObjectCreation<EntityCreatorHelper>(UnsafeDataBagPtr(self),
                                                      args, WrapPyDataSlice);
  } else {
    return ProcessObjectCreation<EntityCreatorHelper>(
        DataBag::EmptyMutable(), args, WrapPyDataSliceAsWholeWithFrozenDataBag);
  }
}

// Returns a DataSlice that represents an object with the given DataBag
// associated with it.
//
// For single argument `arg`, a new object is created for it, e.g. converting a
// Python dictionary or list to Koda Object.
//
// `kwargs` are traversed and key-value pairs are extracted and added as
// attributes of the newly created object.
// If kMode is kNoBag the function should be used as classmethod and resulting
// DataSlice is IsWhole and DataBag is frozen.
template <DataBagFactoryMode kMode>
PyObject* absl_nullable PyDataBag_obj_factory(SelfOrClsType<kMode> self,
                                              PyObject* const* py_args,
                                              Py_ssize_t nargs,
                                              PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(FastcallArgParser(
      /*pos_only_n=*/1, /*optional_positional_only=*/true,
      /*parse_kwargs=*/true, {"itemid"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  if constexpr (kMode == DataBagFactoryMode::kWithBag) {
    return ProcessObjectCreation<ObjectCreatorHelper>(UnsafeDataBagPtr(self),
                                                      args, WrapPyDataSlice);
  } else {
    return ProcessObjectCreation<ObjectCreatorHelper>(
        DataBag::EmptyMutable(), args, WrapPyDataSliceAsWholeWithFrozenDataBag);
  }
}

// Helper function that processes arguments for Entity / Object creators and
// dispatches implementation to -Shaped behavior.
template <class FactoryHelperT>
PyObject* absl_nullable ProcessObjectShapedCreation(
    const DataBagPtr& db, const FastcallArgParser::Args& args) {
  std::optional<DataSlice> res;
  // args.pos_only_args[0] is "shape" positional-only argument.
  DCHECK_NE(args.pos_only_args[0], nullptr);
  const DataSlice::JaggedShape* shape =
      UnwrapJaggedShape(args.pos_only_args[0], "shape");
  if (shape == nullptr) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(
      std::optional<DataSlice> schema_arg,
      ParseSchemaArgWithStringToNamedSchemaConversion(args, "schema"),
      arolla::python::SetPyErrFromStatus(_));
  bool overwrite_schema = false;
  if (!ParseBoolArg(args, "overwrite_schema", overwrite_schema)) {
    return nullptr;
  }
  std::optional<DataSlice> itemid;
  if (!ParseDataSliceArg(args, "itemid", itemid)) {
    return nullptr;
  }

  AdoptionQueue adoption_queue;
  ASSIGN_OR_RETURN(
      std::vector<DataSlice> values,
      ConvertArgsToDataSlices(
          db, /*prohibit_boxing_to_multi_dim_slice=*/shape->rank() != 0,
          args.kw_values, adoption_queue),
      arolla::python::SetPyErrFromStatus(_));
  // Because `EntityCreator` relies on accurate databags of attrs for error
  // messages, and because `EntityCreatorHelper` strips attr databags to avoid
  // double adoption, we need to do adoption before calling the helper to have
  // accurate databags for error messages.
  RETURN_IF_ERROR(
      ((void)arolla::python::ReleasePyGIL(), adoption_queue.AdoptInto(*db)))
      .With([&](const absl::Status& status) {
        return arolla::python::SetPyErrFromStatus(
            CreateItemCreationError(status, schema_arg));
      });
  ASSIGN_OR_RETURN(
      res,
      FactoryHelperT::Shaped(*std::move(shape), args.kw_names, values,
                             schema_arg, overwrite_schema, itemid, db),
      arolla::python::SetPyErrFromStatus(
          CreateItemCreationError(_, schema_arg)));
  return WrapPyDataSlice(*std::move(res));
}

// Returns a DataSlice that represents an Entity with the given DataBag
// associated with it.
//
// It accepts `shape` as an argument to indicate the shape of returned
// DataSlice. The returned DataSlice has a reference to a DataBag and thus can
// have attributes set.
PyObject* absl_nullable PyDataBag_new_factory_shaped(PyObject* self,
                                                     PyObject* const* py_args,
                                                     Py_ssize_t nargs,
                                                     PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(FastcallArgParser(
      /*pos_only_n=*/1, /*parse_kwargs=*/true,
      {"schema", "overwrite_schema", "itemid"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  return ProcessObjectShapedCreation<EntityCreatorHelper>(
      UnsafeDataBagPtr(self), args);
}

// Returns a DataSlice that represents an Object with the given DataBag
// associated with it.
//
// It accepts `shape` as an argument to indicate the shape of returned
// DataSlice. The returned DataSlice has a reference to a DataBag and thus can
// have attributes set.
PyObject* absl_nullable PyDataBag_obj_factory_shaped(PyObject* self,
                                                     PyObject* const* py_args,
                                                     Py_ssize_t nargs,
                                                     PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(FastcallArgParser(
      /*pos_only_n=*/1, /*parse_kwargs=*/true, {"itemid"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  return ProcessObjectShapedCreation<ObjectCreatorHelper>(
      UnsafeDataBagPtr(self), args);
}

// Helper function that processes arguments for Entity / Object creators and
// dispatches implementation to -Like behavior.
template <class FactoryHelperT>
PyObject* absl_nullable ProcessObjectLikeCreation(
    const DataBagPtr& db, const FastcallArgParser::Args& args) {
  std::optional<DataSlice> res;
  // args.pos_only_args[0] is "shape_and_mask_from" positional-only argument.
  DCHECK_NE(args.pos_only_args[0], nullptr);
  const DataSlice* shape_and_mask_from =
      UnwrapDataSlice(args.pos_only_args[0], "shape_and_mask_from");
  if (shape_and_mask_from == nullptr) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(
      std::optional<DataSlice> schema_arg,
      ParseSchemaArgWithStringToNamedSchemaConversion(args, "schema"),
      arolla::python::SetPyErrFromStatus(_));
  bool overwrite_schema = false;
  if (!ParseBoolArg(args, "overwrite_schema", overwrite_schema)) {
    return nullptr;
  }
  std::optional<DataSlice> itemid;
  if (!ParseDataSliceArg(args, "itemid", itemid)) {
    return nullptr;
  }
  AdoptionQueue adoption_queue;
  ASSIGN_OR_RETURN(
      std::vector<DataSlice> values,
      ConvertArgsToDataSlices(db,
                              /*prohibit_boxing_to_multi_dim_slice=*/
                              shape_and_mask_from->GetShape().rank() != 0,
                              args.kw_values, adoption_queue),
      arolla::python::SetPyErrFromStatus(_));
  // Because `EntityCreator` relies on accurate databags of attrs for error
  // messages, and because `EntityCreatorHelper` strips attr databags to avoid
  // double adoption, we need to do adoption before calling the helper to have
  // accurate databags for error messages.
  RETURN_IF_ERROR(
      ((void)arolla::python::ReleasePyGIL(), adoption_queue.AdoptInto(*db)))
      .With([&](const absl::Status& status) {
        return arolla::python::SetPyErrFromStatus(
            CreateItemCreationError(status, schema_arg));
      });
  ASSIGN_OR_RETURN(
      res,
      FactoryHelperT::Like(*shape_and_mask_from, args.kw_names, values,
                           schema_arg, overwrite_schema, itemid, db),
      arolla::python::SetPyErrFromStatus(
          CreateItemCreationError(_, schema_arg)));
  return WrapPyDataSlice(*std::move(res));
}

// Returns a DataSlice that represents an Entity with the given DataBag
// associated with it.
//
// It accepts `shape_and_mask_from` as an argument from which shape and sparsity
// are used to create a DataSlice. The returned DataSlice has a reference to a
// DataBag and thus can have attributes set.
PyObject* absl_nullable PyDataBag_new_factory_like(PyObject* self,
                                                   PyObject* const* py_args,
                                                   Py_ssize_t nargs,
                                                   PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(FastcallArgParser(
      /*pos_only_n=*/1, /*parse_kwargs=*/true,
      {"schema", "overwrite_schema", "itemid"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  return ProcessObjectLikeCreation<EntityCreatorHelper>(UnsafeDataBagPtr(self),
                                                        args);
}

// Returns a DataSlice that represents an Ontity with the given DataBag
// associated with it.
//
// It accepts `shape_and_mask_from` as an argument from which shape and sparsity
// are used to create a DataSlice. The returned DataSlice has a reference to a
// DataBag and thus can have attributes set.
PyObject* absl_nullable PyDataBag_obj_factory_like(PyObject* self,
                                                   PyObject* const* py_args,
                                                   Py_ssize_t nargs,
                                                   PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(FastcallArgParser(
      /*pos_only_n=*/1, /*parse_kwargs=*/true, {"itemid"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  return ProcessObjectLikeCreation<ObjectCreatorHelper>(UnsafeDataBagPtr(self),
                                                        args);
}

// Returns a DataSlice that represents an allocated Entity Schema.
//
// `kwargs` are traversed and key-value pairs are extracted and added as Schema
// attributes of the newly created Schema.
PyObject* absl_nullable PyDataBag_schema_factory(PyObject* self,
                                                 PyObject* const* py_args,
                                                 Py_ssize_t nargs,
                                                 PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/0, /*parse_kwargs=*/true);
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  auto db = UnsafeDataBagPtr(self);
  DataSlice res;
  ASSIGN_OR_RETURN(std::vector<DataSlice> values,
                   UnwrapDataSlices(args.kw_values),
                   arolla::python::SetPyErrFromStatus(_));
  ASSIGN_OR_RETURN(res, CreateSchema(db, args.kw_names, values),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

// Returns a DataSlice that represents a UU Schema computed as a fingerprint of
// its arguments.
//
// Handles `seed` argument. `kwargs` are traversed and key-value pairs are
// extracted and added as Schema attributes of the newly created Schema.
PyObject* absl_nullable PyDataBag_uu_schema_factory(PyObject* self,
                                                    PyObject* const* py_args,
                                                    Py_ssize_t nargs,
                                                    PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/0, /*parse_kwargs=*/true, "seed");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  auto db = UnsafeDataBagPtr(self);
  DataSlice res;
  ASSIGN_OR_RETURN(std::vector<DataSlice> values,
                   UnwrapDataSlices(args.kw_values),
                   arolla::python::SetPyErrFromStatus(_));
  absl::string_view seed("");
  if (!ParseStringOrDataItemArg(args, /*arg_pos=*/0, "seed", seed)) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(res, CreateUuSchema(db, seed, args.kw_names, values),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

// Returns a DataSlice that represents a named schema with its item id derived
// only from its name.
PyObject* absl_nullable PyDataBag_named_schema_factory(PyObject* self,
                                                       PyObject* const* py_args,
                                                       Py_ssize_t nargs,
                                                       PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/1, /*parse_kwargs=*/true);
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  auto db = UnsafeDataBagPtr(self);
  DataSlice res;
  ASSIGN_OR_RETURN(std::vector<DataSlice> values,
                   UnwrapDataSlices(args.kw_values),
                   arolla::python::SetPyErrFromStatus(_));
  absl::string_view name("");
  if (!ParseStringOrDataItemArg(args.pos_only_args[0],
                                "0`, i.e. the positional-only `schema name",
                                name)) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(res, CreateNamedSchema(db, name, args.kw_names, values),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

// Returns a DataSlice that represents an entity with the given DataBag
// associated with it.
//
// Entity IDs are UUIDs computed as fingerprints from the arguments (pointwise).
//
// For single argument `arg`, a new Entity is created for it, e.g. converting a
// Python dictionary or list to Koda Entity.
//
// `kwargs` are traversed and key-value pairs are extracted and added as
// attributes of the newly created entity.
PyObject* absl_nullable PyDataBag_uu_entity_factory(PyObject* self,
                                                    PyObject* const* py_args,
                                                    Py_ssize_t nargs,
                                                    PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(FastcallArgParser(
      /*pos_only_n=*/0, /*parse_kwargs=*/true, {"schema", "overwrite_schema"},
      /*pos_kw_args=*/"seed"));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  auto db = UnsafeDataBagPtr(self);
  AdoptionQueue adoption_queue;
  DataSlice res;
  ASSIGN_OR_RETURN(std::vector<DataSlice> values,
                   ConvertArgsToDataSlices(db, args.kw_values, adoption_queue),
                   arolla::python::SetPyErrFromStatus(_));
  absl::string_view seed_arg("");
  if (!ParseStringOrDataItemArg(args, /*arg_pos=*/0, "seed", seed_arg)) {
    return nullptr;
  }
  std::optional<DataSlice> schema_arg;
  if (!ParseDataSliceArg(args, "schema", schema_arg)) {
    return nullptr;
  }
  bool overwrite_schema = false;
  if (!ParseBoolArg(args, "overwrite_schema", overwrite_schema)) {
    return nullptr;
  }
  // Add `db` to each DataSlice value to avoid double adoption work.
  auto adopted_values = ManyWithBag(values, db);
  // Because `EntityCreator` relies on accurate databags of attrs for error
  // messages, and because `EntityCreatorHelper` strips attr databags to avoid
  // double adoption, we need to do adoption before calling the helper to have
  // accurate databags for error messages.
  RETURN_IF_ERROR(
      ((void)arolla::python::ReleasePyGIL(), adoption_queue.AdoptInto(*db)))
      .With(arolla::python::SetPyErrFromStatus);
  ASSIGN_OR_RETURN(res,
                   CreateUu(db, seed_arg, args.kw_names, adopted_values,
                            schema_arg, overwrite_schema),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

// Returns a DataSlice that represents a uu construct (depending on the factory
// helper) with the given DataBag associated with it. Handles `seed` argument.
//
// `kwargs` are traversed and key-value pairs are extracted and added as
// attributes of the newly created object.
PyObject* absl_nullable PyDataBag_uu_obj_factory(PyObject* self,
                                                 PyObject* const* py_args,
                                                 Py_ssize_t nargs,
                                                 PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/0, /*parse_kwargs=*/true, "seed");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  auto db = UnsafeDataBagPtr(self);
  AdoptionQueue adoption_queue;
  DataSlice res;
  ASSIGN_OR_RETURN(std::vector<DataSlice> values,
                   ConvertArgsToDataSlices(db, args.kw_values, adoption_queue),
                   arolla::python::SetPyErrFromStatus(_));
  absl::string_view seed("");
  if (!ParseStringOrDataItemArg(args, /*arg_pos=*/0, "seed", seed)) {
    return nullptr;
  }
  // Add `db` to each DataSlice value to avoid double adoption work.
  auto adopted_values = ManyWithBag(values, db);
  RETURN_IF_ERROR(
      ((void)arolla::python::ReleasePyGIL(), adoption_queue.AdoptInto(*db)))
      .With(arolla::python::SetPyErrFromStatus);
  ASSIGN_OR_RETURN(res, CreateUuObject(db, seed, args.kw_names, adopted_values),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

namespace {

// Converts Python dictionary to a DataSlice of keys and a DataSlice of values.
// Nested dicts are not supported in order to preserve compatibility with
// tracing. For deep conversion, kd.from_py should be used, instead.
absl::Status ConvertDictKeysAndValues(PyObject* py_obj,
                                      AdoptionQueue& adoption_queue,
                                      std::optional<DataSlice>& keys,
                                      std::optional<DataSlice>& values) {
  size_t dict_size = PyDict_Size(py_obj);
  std::vector<PyObject*> py_keys(dict_size);
  std::vector<PyObject*> py_values(dict_size);
  Py_ssize_t pos = 0;
  for (size_t i = 0; i < dict_size; ++i) {
    auto check = PyDict_Next(py_obj, &pos, &py_keys[i], &py_values[i]);
    DCHECK(check);
  }
  DCHECK(!PyDict_Next(py_obj, &pos, nullptr, nullptr));

  ASSIGN_OR_RETURN(keys,
                   DataSliceFromPyFlatList(
                       py_keys, DataSlice::JaggedShape::FlatFromSize(dict_size),
                       /*schema=*/internal::DataItem(),  // auto-detect.
                       adoption_queue));
  ASSIGN_OR_RETURN(
      values, DataSliceFromPyFlatList(
                  py_values, DataSlice::JaggedShape::FlatFromSize(dict_size),
                  /*schema=*/internal::DataItem(),  // auto-detect.
                  adoption_queue));
  return absl::OkStatus();
}

// Converts `py_items_or_keys` and `py_values` into DataSlices `keys` and
// `values` if present and if possible. On success, returns true. On failure,
// sets Python error and returns false.
bool NormalizeDictKeysAndValues(PyObject* py_items_or_keys, PyObject* py_values,
                                bool prohibit_boxing_to_multi_dim_slice,
                                const DataBagPtr& db,
                                AdoptionQueue& adoption_queue,
                                std::optional<DataSlice>& keys,
                                std::optional<DataSlice>& values) {
  if (py_values && py_values != Py_None) {
    if (PyDict_Check(py_items_or_keys) || PyList_Check(py_items_or_keys) ||
        PyTuple_Check(py_items_or_keys)) {
      PyErr_Format(
          PyExc_TypeError,
          "`items_or_keys` must be a DataSlice or DataItem (or convertible to "
          "DataItem) if `values` is provided, but got %s",
          Py_TYPE(py_items_or_keys)->tp_name);
      return false;
    }
    ASSIGN_OR_RETURN(keys,
                     DataSliceFromPyValue(py_items_or_keys, adoption_queue),
                     (arolla::python::SetPyErrFromStatus(_), false));
    ASSIGN_OR_RETURN(values, DataSliceFromPyValue(py_values, adoption_queue),
                     (arolla::python::SetPyErrFromStatus(_), false));
    return true;
  }
  if (py_items_or_keys && py_items_or_keys != Py_None) {
    if (!PyDict_Check(py_items_or_keys)) {
      PyErr_Format(
          PyExc_TypeError,
          "`items_or_keys` must be a Python dict if `values` is not provided, "
          "but got %s",
          Py_TYPE(py_items_or_keys)->tp_name);
      return false;
    }
    if (prohibit_boxing_to_multi_dim_slice) {
      PyErr_SetString(
          PyExc_ValueError,
          "cannot create a DataSlice of dicts from a Python dictionary, only "
          "DataItem can be created directly from Python dictionary");
      return false;
    }
    if (auto status = ConvertDictKeysAndValues(py_items_or_keys, adoption_queue,
                                               keys, values);
        !status.ok()) {
      arolla::python::SetPyErrFromStatus(status);
      return false;
    }
  }
  return true;
}

}  // namespace

PyObject* absl_nullable PyDataBag_dict_shaped(PyObject* self,
                                              PyObject* const* args,
                                              Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 7) {
    PyErr_SetString(PyExc_ValueError,
                    "DataBag.dict_shaped accepts exactly 6 arguments");
    return nullptr;
  }
  const auto& self_db = UnsafeDataBagPtr(self);
  PyObject* py_shape = args[0];
  PyObject* py_items_or_keys = args[1];
  PyObject* py_values = args[2];
  PyObject* py_key_schema = args[3];
  PyObject* py_value_schema = args[4];
  PyObject* py_schema = args[5];
  PyObject* py_itemid = args[6];

  const DataSlice::JaggedShape* shape = UnwrapJaggedShape(py_shape, "shape");
  if (shape == nullptr) {
    return nullptr;
  }
  AdoptionQueue adoption_queue;
  std::optional<DataSlice> keys;
  std::optional<DataSlice> values;
  if (!NormalizeDictKeysAndValues(py_items_or_keys, py_values,
                                  shape->rank() > 0, self_db, adoption_queue,
                                  keys, values)) {
    // Error message is set in NormalizeDictKeysAndValues.
    return nullptr;
  }
  std::optional<DataSlice> key_schema;
  std::optional<DataSlice> value_schema;
  std::optional<DataSlice> schema;
  std::optional<DataSlice> itemid;
  if (!UnwrapDataSliceOptionalArg(py_key_schema, "key_schema", key_schema) ||
      !UnwrapDataSliceOptionalArg(py_value_schema, "value_schema",
                                  value_schema) ||
      !UnwrapDataSliceOptionalArg(py_schema, "schema", schema) ||
      !UnwrapDataSliceOptionalArg(py_itemid, "itemid", itemid)) {
    return nullptr;
  }
  // Replacing the DataBag to avoid double adoption.
  auto [adopted_keys, adopted_values] = FewWithBag(self_db, keys, values);
  ASSIGN_OR_RETURN(
      auto res,
      CreateDictShaped(self_db, *std::move(shape), adopted_keys, adopted_values,
                       schema, key_schema, value_schema, itemid),
      arolla::python::SetPyErrFromStatus(_));
  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                   adoption_queue.AdoptInto(*self_db)))
      .With(arolla::python::SetPyErrFromStatus);
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_dict_like(PyObject* self,
                                            PyObject* const* args,
                                            Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 7) {
    PyErr_SetString(PyExc_ValueError,
                    "DataBag._dict_like accepts exactly 6 arguments");
    return nullptr;
  }
  const auto& self_db = UnsafeDataBagPtr(self);
  PyObject* py_shape_and_mask_from = args[0];
  PyObject* py_items_or_keys = args[1];
  PyObject* py_values = args[2];
  PyObject* py_key_schema = args[3];
  PyObject* py_value_schema = args[4];
  PyObject* py_schema = args[5];
  PyObject* py_itemid = args[6];

  auto shape_and_mask_from =
      UnwrapDataSlice(py_shape_and_mask_from, "shape_and_mask_from");
  if (shape_and_mask_from == nullptr) {
    return nullptr;
  }
  AdoptionQueue adoption_queue;
  std::optional<DataSlice> keys;
  std::optional<DataSlice> values;
  if (!NormalizeDictKeysAndValues(py_items_or_keys, py_values,
                                  shape_and_mask_from->GetShape().rank() > 0,
                                  self_db, adoption_queue, keys, values)) {
    // Error message is set in NormalizeDictKeysAndValues.
    return nullptr;
  }
  std::optional<DataSlice> key_schema;
  std::optional<DataSlice> value_schema;
  std::optional<DataSlice> schema;
  std::optional<DataSlice> itemid;
  if (!UnwrapDataSliceOptionalArg(py_key_schema, "key_schema", key_schema) ||
      !UnwrapDataSliceOptionalArg(py_value_schema, "value_schema",
                                  value_schema) ||
      !UnwrapDataSliceOptionalArg(py_schema, "schema", schema) ||
      !UnwrapDataSliceOptionalArg(py_itemid, "itemid", itemid)) {
    return nullptr;
  }
  // Replacing the DataBag to avoid double adoption.
  auto [adopted_keys, adopted_values] = FewWithBag(self_db, keys, values);
  ASSIGN_OR_RETURN(
      auto res,
      CreateDictLike(UnsafeDataBagPtr(self), *shape_and_mask_from, adopted_keys,
                     adopted_values, schema, key_schema, value_schema, itemid),
      arolla::python::SetPyErrFromStatus(_));
  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                   adoption_queue.AdoptInto(*self_db)))
      .With(arolla::python::SetPyErrFromStatus);
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_list(PyObject* self, PyObject* const* args,
                                       Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 4) {
    PyErr_Format(PyExc_ValueError,
                 "DataBag._list accepts exactly 4 arguments, got %d", nargs);
    return nullptr;
  }
  const auto& self_db = UnsafeDataBagPtr(self);
  PyObject* const py_values = args[0];
  PyObject* const py_item_schema = args[1];
  PyObject* const py_schema = args[2];
  PyObject* const py_itemid = args[3];

  std::optional<DataSlice> item_schema;
  std::optional<DataSlice> schema;
  std::optional<DataSlice> itemid;
  if (!UnwrapDataSliceOptionalArg(py_item_schema, "item_schema", item_schema) ||
      !UnwrapDataSliceOptionalArg(py_schema, "schema", schema) ||
      !UnwrapDataSliceOptionalArg(py_itemid, "itemid", itemid)) {
    return nullptr;
  }

  std::optional<DataSlice> res;
  if (Py_IsNone(py_values)) {
    ASSIGN_OR_RETURN(res, CreateEmptyList(self_db, schema, item_schema, itemid),
                     arolla::python::SetPyErrFromStatus(_));
  } else {
    if (arolla::python::IsPyQValueInstance(py_values) &&
        arolla::python::UnsafeUnwrapPyQValue(py_values).GetType() ==
            arolla::GetQType<DataSlice>()) {
      PyErr_SetString(
          PyExc_TypeError,
          "kd.list takes a Python list rather than DataSlice as an input, "
          "please use kd.implode(ds) to create lists from ds");
      return nullptr;
    }
    AdoptionQueue adoption_queue;
    ASSIGN_OR_RETURN(auto item_schema_for_boxing,
                     ListItemSchemaForBoxing(item_schema, schema),
                     arolla::python::SetPyErrFromStatus(_));
    ASSIGN_OR_RETURN(auto values,
                     DataSliceFromPyValue(py_values, adoption_queue,
                                          /*schema=*/item_schema_for_boxing),
                     arolla::python::SetPyErrFromStatus(_));
    // Replacing the DataBag to avoid double adoption.
    values = values.WithBag(self_db);
    ASSIGN_OR_RETURN(
        res, CreateNestedList(self_db, values, schema, item_schema, itemid),
        arolla::python::SetPyErrFromStatus(_));
    RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                     adoption_queue.AdoptInto(*self_db)))
        .With(arolla::python::SetPyErrFromStatus);
  }
  return WrapPyDataSlice(*std::move(res));
}

PyObject* absl_nullable PyDataBag_list_schema(PyObject* self,
                                              PyObject* const* py_args,
                                              Py_ssize_t nargs,
                                              PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/0, /*parse_kwargs=*/false, "item_schema");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  if (args.pos_kw_values[0] == nullptr) {
    PyErr_Format(
        PyExc_ValueError,
        "missing required argument to DataBag._list_schema: `item_schema`");
    return nullptr;
  }

  auto db = UnsafeDataBagPtr(self);
  const DataSlice* item_schema =
      UnwrapDataSlice(args.pos_kw_values[0], "item_schema");
  if (item_schema == nullptr) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(DataSlice res, CreateListSchema(db, *item_schema),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_dict_schema(PyObject* self,
                                              PyObject* const* py_args,
                                              Py_ssize_t nargs,
                                              PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/0, /*parse_kwargs=*/false, "key_schema", "value_schema");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  if (args.pos_kw_values[0] == nullptr) {
    PyErr_Format(
        PyExc_ValueError,
        "missing required argument to DataBag._dict_schema: `key_schema`");
    return nullptr;
  }
  if (args.pos_kw_values[1] == nullptr) {
    PyErr_Format(
        PyExc_ValueError,
        "missing required argument to DataBag._dict_schema: `value_schema`");
    return nullptr;
  }

  auto db = UnsafeDataBagPtr(self);
  const DataSlice* key_schema =
      UnwrapDataSlice(args.pos_kw_values[0], "key_schema");
  if (key_schema == nullptr) {
    return nullptr;
  }
  const DataSlice* value_schema =
      UnwrapDataSlice(args.pos_kw_values[1], "value_schema");
  if (value_schema == nullptr) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(DataSlice res,
                   CreateDictSchema(db, *key_schema, *value_schema),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_list_shaped(PyObject* self,
                                              PyObject* const* args,
                                              Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 5) {
    PyErr_Format(PyExc_ValueError,
                 "DataBag._list_shaped accepts exactly 4 arguments, got %d",
                 nargs);
    return nullptr;
  }
  const auto& self_db = UnsafeDataBagPtr(self);
  PyObject* const py_shape = args[0];
  PyObject* const py_values = args[1];
  PyObject* const py_item_schema = args[2];
  PyObject* const py_schema = args[3];
  PyObject* const py_itemid = args[4];

  const DataSlice::JaggedShape* shape = UnwrapJaggedShape(py_shape, "shape");
  if (shape == nullptr) {
    return nullptr;
  }

  AdoptionQueue adoption_queue;
  std::optional<DataSlice> item_schema;
  std::optional<DataSlice> schema;
  std::optional<DataSlice> itemid;
  if (!UnwrapDataSliceOptionalArg(py_item_schema, "item_schema", item_schema) ||
      !UnwrapDataSliceOptionalArg(py_schema, "schema", schema) ||
      !UnwrapDataSliceOptionalArg(py_itemid, "itemid", itemid)) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(auto item_schema_for_boxing,
                   ListItemSchemaForBoxing(item_schema, schema),
                   arolla::python::SetPyErrFromStatus(_));
  std::optional<DataSlice> values;
  if (!Py_IsNone(py_values)) {
    ASSIGN_OR_RETURN(values,
                     DataSliceFromPyValue(py_values, adoption_queue,
                                          /*schema=*/item_schema_for_boxing),
                     arolla::python::SetPyErrFromStatus(_));
    // Replacing the DataBag to avoid double adoption.
    values = values->WithBag(self_db);
  }
  ASSIGN_OR_RETURN(
      auto res,
      CreateListShaped(self_db, *shape, values, schema, item_schema, itemid),
      arolla::python::SetPyErrFromStatus(_));

  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                   adoption_queue.AdoptInto(*self_db)))
      .With(arolla::python::SetPyErrFromStatus);
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_list_like(PyObject* self,
                                            PyObject* const* args,
                                            Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 5) {
    PyErr_Format(PyExc_ValueError,
                 "DataBag._list_like accepts exactly 5 arguments, got %d",
                 nargs);
    return nullptr;
  }
  const auto& self_db = UnsafeDataBagPtr(self);
  PyObject* const py_shape_and_mask_from = args[0];
  PyObject* const py_values = args[1];
  PyObject* const py_item_schema = args[2];
  PyObject* const py_schema = args[3];
  PyObject* const py_itemid = args[4];

  auto shape_and_mask_from =
      UnwrapDataSlice(py_shape_and_mask_from, "shape_and_mask_from");
  if (shape_and_mask_from == nullptr) {
    return nullptr;
  }
  std::optional<DataSlice> item_schema;
  std::optional<DataSlice> schema;
  std::optional<DataSlice> itemid;
  if (!UnwrapDataSliceOptionalArg(py_item_schema, "item_schema", item_schema) ||
      !UnwrapDataSliceOptionalArg(py_schema, "schema", schema) ||
      !UnwrapDataSliceOptionalArg(py_itemid, "itemid", itemid)) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(auto item_schema_for_boxing,
                   ListItemSchemaForBoxing(item_schema, schema),
                   arolla::python::SetPyErrFromStatus(_));
  AdoptionQueue adoption_queue;
  std::optional<DataSlice> values;
  if (!Py_IsNone(py_values)) {
    ASSIGN_OR_RETURN(values,
                     DataSliceFromPyValue(py_values, adoption_queue,
                                          /*schema=*/item_schema_for_boxing),
                     arolla::python::SetPyErrFromStatus(_));
    // Replacing the DataBag to avoid double adoption.
    values = values->WithBag(self_db);
  }
  ASSIGN_OR_RETURN(auto res,
                   CreateListLike(self_db, *shape_and_mask_from, values, schema,
                                  item_schema, itemid),
                   arolla::python::SetPyErrFromStatus(_));
  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                   adoption_queue.AdoptInto(*self_db)))
      .With(arolla::python::SetPyErrFromStatus);
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_implode(PyObject* self, PyObject* const* args,
                                          Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 3) {
    PyErr_Format(PyExc_ValueError,
                 "DataBag._implode accepts exactly 3 arguments, got %d", nargs);
    return nullptr;
  }

  const auto& self_db = UnsafeDataBagPtr(self);
  PyObject* const py_x = args[0];
  PyObject* const py_ndim = args[1];
  PyObject* const py_itemid = args[2];

  const DataSlice* x_ptr = UnwrapDataSlice(py_x, "x");
  if (x_ptr == nullptr) {
    return nullptr;
  }
  Py_ssize_t ndim = PyLong_AsSsize_t(py_ndim);
  if (ndim == -1 && PyErr_Occurred() != nullptr) {
    return nullptr;
  }
  std::optional<DataSlice> itemid;
  if (!UnwrapDataSliceOptionalArg(py_itemid, "itemid", itemid)) {
    return nullptr;
  }

  ASSIGN_OR_RETURN(DataSlice res,
                   ((void)arolla::python::ReleasePyGIL(),
                    Implode(self_db, *x_ptr, ndim, itemid)),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_concat_lists(PyObject* self,
                                               PyObject* const* args,
                                               Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& self_db = UnsafeDataBagPtr(self);

  std::vector<DataSlice> inputs;
  inputs.reserve(nargs);
  for (Py_ssize_t i = 0; i < nargs; ++i) {
    const DataSlice* input = UnwrapDataSlice(args[i], "*lists");
    if (input == nullptr) {
      return nullptr;
    }
    inputs.push_back(*input);
  }

  ASSIGN_OR_RETURN(DataSlice res,
                   ((void)arolla::python::ReleasePyGIL(),
                    ConcatLists(self_db, std::move(inputs))),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataBag_merge_inplace(PyObject* self,
                                                PyObject* const* args,
                                                Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs < 3) {
    PyErr_Format(PyExc_ValueError,
                 "DataBag._inplace_merge accepts at least 3 arguments, got %d",
                 nargs);
    return nullptr;
  }
  int overwrite = PyObject_IsTrue(args[0]);
  if (overwrite == -1) return nullptr;
  int allow_data_conflicts = PyObject_IsTrue(args[1]);
  if (allow_data_conflicts == -1) return nullptr;
  int allow_schema_conflicts = PyObject_IsTrue(args[2]);
  if (allow_schema_conflicts == -1) return nullptr;
  const auto& db = UnsafeDataBagPtr(self);
  for (int i = 3; i < nargs; ++i) {
    auto other = UnwrapDataBagPtr(args[i], "each DataBag to be merged");
    if (other == std::nullopt) return nullptr;
    if (*other == nullptr) {
      PyErr_SetString(
          PyExc_TypeError,
          "expecting each DataBag to be merged to be a DataBag, got None");
      return nullptr;
    }
    RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                     db->MergeInplace(*other, overwrite, allow_data_conflicts,
                                      allow_schema_conflicts)))
        .With([&](const absl::Status& status) {
          return arolla::python::SetPyErrFromStatus(
              KodaErrorCausedByMergeConflictError(db, *other)(status));
        });
  }
  Py_RETURN_NONE;
}

PyObject* absl_nullable PyDataBag_overwriting_merge_update(PyObject* self,
                                                           PyObject* other_db) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& db = UnsafeDataBagPtr(self);
  auto other = UnwrapDataBagPtr(other_db, "DataBag to be merged");
  if (other == std::nullopt) return nullptr;
  if (*other == nullptr) {
    PyErr_SetString(PyExc_TypeError,
                    "expecting DataBag to be merged to be a DataBag, got None");
    return nullptr;
  }
  ASSIGN_OR_RETURN(auto update,
                   ((void)arolla::python::ReleasePyGIL(),
                    db->CreateOverwritingMergeUpdate(*other)),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapDataBagPtr(std::move(update));
}

PyObject* absl_nullable PyDataBag_adopt(PyObject* self, PyObject* ds) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataBagPtr& db = UnsafeDataBagPtr(self);
  const DataSlice* slice = UnwrapDataSlice(ds, "slice");
  if (!slice) {
    return nullptr;
  }

  AdoptionQueue adoption_queue;
  adoption_queue.Add(*slice);
  RETURN_IF_ERROR(
      ((void)arolla::python::ReleasePyGIL(), adoption_queue.AdoptInto(*db)))
      .With(arolla::python::SetPyErrFromStatus);

  return WrapPyDataSlice(slice->WithBag(db));
}

PyObject* absl_nullable PyDataBag_adopt_stub(PyObject* self, PyObject* ds) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataBagPtr& db = UnsafeDataBagPtr(self);
  const DataSlice* slice = UnwrapDataSlice(ds, "slice");
  if (!slice) {
    return nullptr;
  }
  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(), AdoptStub(db, *slice)))
      .With(arolla::python::SetPyErrFromStatus);
  return WrapPyDataSlice(slice->WithBag(db));
}

PyObject* absl_nullable PyDataBag_merge_fallbacks(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& db = UnsafeDataBagPtr(self);
  ASSIGN_OR_RETURN(auto res,
                   ((void)arolla::python::ReleasePyGIL(), db->MergeFallbacks()),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapDataBagPtr(std::move(res));
}

PyObject* absl_nullable PyDataBag_fork(PyObject* self, PyObject* const* py_args,
                                       Py_ssize_t nargs, PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/0, /*parse_kwargs=*/false, "mutable");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  bool _mutable = true;
  if (args.pos_kw_values[0] != nullptr) {
    _mutable = PyObject_IsTrue(args.pos_kw_values[0]);
  }

  const auto& db = UnsafeDataBagPtr(self);
  ASSIGN_OR_RETURN(auto res, db->Fork(/*immutable=*/!_mutable),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapDataBagPtr(std::move(res));
}

template <absl::StatusOr<std::string> ToStrFunc(const DataBagPtr&, int64_t)>
PyObject* absl_nullable PyDataBag_contents_repr(PyObject* self,
                                                PyObject* const* py_args,
                                                Py_ssize_t nargs,
                                                PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/0, /*parse_kwargs=*/false,
      std::initializer_list<absl::string_view>{"triple_limit"});
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  const DataBagPtr db = UnsafeDataBagPtr(self);
  int64_t triple_limit = kDefaultTripleReprLimit;
  if (auto it = args.kw_only_args.find("triple_limit");
      it != args.kw_only_args.end()) {
    triple_limit = PyLong_AsLongLong(it->second);
    if (triple_limit == -1 && PyErr_Occurred()) {
      return nullptr;
    }
  }

  ASSIGN_OR_RETURN(
      std::string str,
      ((void)arolla::python::ReleasePyGIL(), ToStrFunc(db, triple_limit)),
      arolla::python::SetPyErrFromStatus(_));
  return PyUnicode_FromStringAndSize(str.c_str(), str.size());
}

PyObject* absl_nullable PyDataBag_from_proto(PyObject* self,
                                             PyObject* const* args,
                                             Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataBagPtr db = UnsafeDataBagPtr(self);
  if (nargs != 4) {
    PyErr_Format(PyExc_ValueError,
                 "DataBag._from_proto accepts exactly 4 arguments, got %d",
                 nargs);
    return nullptr;
  }
  PyObject* py_messages_list = args[0];    // Borrowed.
  PyObject* py_extensions_list = args[1];  // Borrowed.
  PyObject* py_itemid = args[2];           // Borrowed.
  PyObject* py_schema = args[3];           // Borrowed.

  if (!PyList_CheckExact(py_messages_list)) {
    PyErr_Format(PyExc_ValueError,
                 "DataBag._from_proto expects messages to be a list, got %s",
                 Py_TYPE(py_messages_list)->tp_name);
    return nullptr;
  }
  const Py_ssize_t messages_list_len = PyList_Size(py_messages_list);
  std::vector<PyObject*> py_objects(messages_list_len);
  for (Py_ssize_t i = 0; i < messages_list_len; ++i) {
    PyObject* py_message = PyList_GetItem(py_messages_list, i);  // Borrowed.
    if (!py_message) {
      return nullptr;
    }
    py_objects[i] = py_message;
  }

  std::vector<absl::string_view> extensions;
  {
    // None is interpreted as empty list.
    if (!Py_IsNone(py_extensions_list)) {
      if (!PyList_CheckExact(py_extensions_list)) {
        PyErr_Format(PyExc_ValueError,
                     "DataBag._from_proto expects extensions to be a "
                     "list, got %s",
                     Py_TYPE(py_extensions_list)->tp_name);
        return nullptr;
      }
      const Py_ssize_t extensions_len = PyList_Size(py_extensions_list);
      extensions.reserve(extensions_len);
      for (Py_ssize_t i = 0; i < extensions_len; ++i) {
        PyObject* py_extension_str =
            PyList_GetItem(py_extensions_list, i);  // Borrowed.
        if (!py_extension_str) {
          return nullptr;
        }
        if (!PyUnicode_CheckExact(py_extension_str)) {
          PyErr_Format(PyExc_ValueError, "expected extension to be str, got %s",
                       Py_TYPE(py_extension_str)->tp_name);
          return nullptr;
        }
        Py_ssize_t extension_str_size = 0;
        const char* extension_str =
            PyUnicode_AsUTF8AndSize(py_extension_str, &extension_str_size);
        extensions.emplace_back(extension_str, extension_str_size);
      }
    }
  }

  std::optional<DataSlice> itemid;
  std::optional<DataSlice> schema;
  if (!UnwrapDataSliceOptionalArg(py_itemid, "itemid", itemid) ||
      !UnwrapDataSliceOptionalArg(py_schema, "schema", schema)) {
    return nullptr;
  }

  ASSIGN_OR_RETURN(DataSlice result,
                   FromProtoObjects(db, py_objects, extensions, itemid, schema),
                   arolla::python::SetPyErrFromStatus(_));

  return WrapPyDataSlice(std::move(result));
}

PyObject* absl_nullable PyDataBag_schema_from_proto(PyObject* self,
                                                    PyObject* const* args,
                                                    Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataBagPtr db = UnsafeDataBagPtr(self);
  if (nargs != 2) {
    PyErr_Format(
        PyExc_ValueError,
        "DataBag._schema_from_proto accepts exactly 2 arguments, got %d",
        nargs);
    return nullptr;
  }
  PyObject* py_message = args[0];          // Borrowed.
  PyObject* py_extensions_list = args[1];  // Borrowed.

  ASSIGN_OR_RETURN((auto [message_ptr, message_owner]),
                   UnwrapPyProtoMessage(py_message),
                   arolla::python::SetPyErrFromStatus(_));
  const auto* message_descriptor = message_ptr->GetDescriptor();
  DCHECK(message_descriptor != nullptr);

  std::vector<absl::string_view> extensions;
  {
    // None is interpreted as empty list.
    if (!Py_IsNone(py_extensions_list)) {
      if (!PyList_CheckExact(py_extensions_list)) {
        PyErr_Format(PyExc_ValueError,
                     "DataBag._schema_from_proto expects extensions to be a "
                     "list, got %s",
                     Py_TYPE(py_extensions_list)->tp_name);
        return nullptr;
      }
      const Py_ssize_t extensions_len = PyList_Size(py_extensions_list);
      extensions.reserve(extensions_len);
      for (Py_ssize_t i = 0; i < extensions_len; ++i) {
        PyObject* py_extension_str =
            PyList_GetItem(py_extensions_list, i);  // Borrowed.
        if (!py_extension_str) {
          return nullptr;
        }
        if (!PyUnicode_CheckExact(py_extension_str)) {
          PyErr_Format(PyExc_ValueError, "expected extension to be str, got %s",
                       Py_TYPE(py_extension_str)->tp_name);
          return nullptr;
        }
        Py_ssize_t extension_str_size = 0;
        const char* extension_str =
            PyUnicode_AsUTF8AndSize(py_extension_str, &extension_str_size);
        extensions.emplace_back(extension_str, extension_str_size);
      }
    }
  }

  ASSIGN_OR_RETURN(
      DataSlice schema,
      SchemaFromProto(db, message_ptr->GetDescriptor(), extensions),
      arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(schema));
}

PyObject* absl_nullable PyDataBag_get_approx_size(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataBagPtr& db = UnsafeDataBagPtr(self);
  int64_t size = 0;
  {
    arolla::python::ReleasePyGIL guard;
    FlattenFallbackFinder fallback_finder(*db);
    size = db->GetImpl().GetApproxTotalSize();
    for (const internal::DataBagImpl* fallback :
         fallback_finder.GetFlattenFallbacks()) {
      size += fallback->GetApproxTotalSize();
    }
  }
  return PyLong_FromLongLong(size);
}

PyObject* absl_nullable PyDataBag_get_approx_byte_size(PyObject* self,
                                                       PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataBagPtr& db = UnsafeDataBagPtr(self);
  int64_t size =
      ((void)arolla::python::ReleasePyGIL(), db->GetApproxByteSize());
  return PyLong_FromLongLong(size);
}

PyObject* absl_nullable PyDataBag_is_empty(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataBagPtr& db = UnsafeDataBagPtr(self);
  return PyBool_FromLong(db->IsEmpty() ? 1 : 0);
}

PyMethodDef kPyDataBag_methods[] = {
    {"is_mutable", (PyCFunction)PyDataBag_is_mutable, METH_NOARGS,
     "is_mutable($self, /)\n"
     "--\n\n"
     "Returns present iff this DataBag is mutable."},
    {"empty", (PyCFunction)PyDataBag_empty, METH_CLASS | METH_NOARGS,
     "empty($type, /)\n"
     "--\n\n"
     "Returns an empty immutable DataBag."},
    {"empty_mutable", (PyCFunction)PyDataBag_empty_mutable,
     METH_CLASS | METH_NOARGS,
     "empty_mutable($type, /)\n"
     "--\n\n"
     "Returns an empty mutable DataBag. Only works in eager mode."},
    {"new", (PyCFunction)PyDataBag_new_factory<DataBagFactoryMode::kWithBag>,
     METH_FASTCALL | METH_KEYWORDS,
     "new($self, /, *, schema=None, overwrite_schema=False, itemid=None, "
     "**attrs)\n"
     "--\n\n"
     R"""(Creates Entities with given attrs.

Args:
  schema: optional DataSlice schema. If not specified, a new explicit schema
    will be automatically created based on the schemas of the passed **attrs.
  overwrite_schema: if schema attribute is missing and the attribute is being
    set through `attrs`, schema is successfully updated.
  itemid: optional ITEMID DataSlice used as ItemIds of the resulting entities.
    itemid will only be set when the args is not a primitive or primitive slice
    if args present.
  **attrs: attrs to set in the returned Entity.

Returns:
  data_slice.DataSlice with the given attrs.)"""},
    {"_new_no_bag",
     (PyCFunction)PyDataBag_new_factory<DataBagFactoryMode::kNoBag>,
     METH_CLASS | METH_FASTCALL | METH_KEYWORDS,
     "_new_no_bag($type, /, *, schema=None, overwrite_schema=False, "
     "itemid=None, **attrs)\n"
     "--\n\n"
     ""
     "Same as `db.new` but without a DataBag. Returns a whole DataSlice with "
     "newly created frozen DataBag."
     ""},
    {"new_shaped", (PyCFunction)PyDataBag_new_factory_shaped,
     METH_FASTCALL | METH_KEYWORDS,
     "new_shaped($self, shape, /, *, schema=None, overwrite_schema=False, "
     "itemid=None, **attrs)\n"
     "--\n\n"
     R"""(Creates new Entities with the given shape.

Args:
  shape: JaggedShape that the returned DataSlice will have.
  schema: optional DataSlice schema. If not specified, a new explicit schema
    will be automatically created based on the schemas of the passed **attrs.
  overwrite_schema: if schema attribute is missing and the attribute is being
    set through `attrs`, schema is successfully updated.
  itemid: optional ITEMID DataSlice used as ItemIds of the resulting entities.
  **attrs: attrs to set in the returned Entity.

Returns:
  data_slice.DataSlice with the given attrs.)"""},
    {"new_like", (PyCFunction)PyDataBag_new_factory_like,
     METH_FASTCALL | METH_KEYWORDS,
     "new_like($self, shape_and_mask_from, /, *, schema=None, "
     "overwrite_schema=False, itemid=None, **attrs)\n"
     "--\n\n"
     R"""(Creates new Entities with the shape and sparsity from shape_and_mask_from.

Args:
  shape_and_mask_from: DataSlice, whose shape and sparsity the returned
    DataSlice will have.
  schema: optional DataSlice schema. If not specified, a new explicit schema
    will be automatically created based on the schemas of the passed **attrs.
  overwrite_schema: if schema attribute is missing and the attribute is being
    set through `attrs`, schema is successfully updated.
  itemid: optional ITEMID DataSlice used as ItemIds of the resulting entities.
  **attrs: attrs to set in the returned Entity.

Returns:
  data_slice.DataSlice with the given attrs.)"""},
    {"obj", (PyCFunction)PyDataBag_obj_factory<DataBagFactoryMode::kWithBag>,
     METH_FASTCALL | METH_KEYWORDS,
     "obj($self, arg, /, *, itemid=None, **attrs)\n"
     "--\n\n"
     R"""(Creates new Objects with an implicit stored schema.

Returned DataSlice has OBJECT schema.

Args:
  arg: optional Koda object or Python primitive to be converted to an Object.
  itemid: optional ITEMID DataSlice used as ItemIds of the resulting obj(s).
    ItemIds will only be set when the arg is not provided, otherwise an error
      will be raised.
  **attrs: attrs to set on the returned object.

Returns:
  data_slice.DataSlice with the given attrs and kd.OBJECT schema.)"""},
    {"_obj_no_bag",
     (PyCFunction)PyDataBag_obj_factory<DataBagFactoryMode::kNoBag>,
     METH_CLASS | METH_FASTCALL | METH_KEYWORDS,
     "_obj_no_bag($type, arg, /, *, itemid=None, **attrs)\n"
     "--\n\n"
     ""
     "Same as `db.obj` but without a DataBag. Returns a whole DataSlice with "
     "newly created frozen DataBag."
     ""},
    {"obj_shaped", (PyCFunction)PyDataBag_obj_factory_shaped,
     METH_FASTCALL | METH_KEYWORDS,
     "obj_shaped($self, shape, /, *, itemid=None, **attrs)\n"
     "--\n\n"
     R"""(Creates Objects with the given shape.

Returned DataSlice has OBJECT schema.

Args:
  shape: JaggedShape that the returned DataSlice will have.
  itemid: optional ITEMID DataSlice used as ItemIds of the resulting obj(s).
  **attrs: attrs to set in the returned Entity.

Returns:
  data_slice.DataSlice with the given attrs.)"""},
    {"obj_like", (PyCFunction)PyDataBag_obj_factory_like,
     METH_FASTCALL | METH_KEYWORDS,
     "obj_like($self, shape_and_mask_from, /, *, itemid=None, **attrs)\n"
     "--\n\n"
     R"""(Creates Objects with shape and sparsity from shape_and_mask_from.

Returned DataSlice has OBJECT schema.

Args:
  shape_and_mask_from: DataSlice, whose shape and sparsity the returned
    DataSlice will have.
  itemid: optional ITEMID DataSlice used as ItemIds of the resulting obj(s).
  db: optional DataBag where entities are created.
  **attrs: attrs to set in the returned Entity.

Returns:
  data_slice.DataSlice with the given attrs.)"""},
    {"uu", (PyCFunction)PyDataBag_uu_entity_factory,
     METH_FASTCALL | METH_KEYWORDS,
     "uu($self, /, seed='', *, schema=None, overwrite_schema=False, **kwargs)\n"
     "--\n\n"
     R"""(Creates an item whose ids are uuid(s) with the set attributes.

In order to create a different "Type" from the same arguments, use
`seed` key with the desired value, e.g.

kd.uu(seed='type_1', x=kd.slice([1, 2, 3]), y=kd.slice([4, 5, 6]))

and

kd.uu(seed='type_2', x=kd.slice([1, 2, 3]), y=kd.slice([4, 5, 6]))

have different ids.

If 'schema' is provided, the resulting DataSlice has the provided schema.
Otherwise, uses the corresponding uuschema instead.

Args:
  seed: (str) Allows different item(s) to have different ids when created
    from the same inputs.
  schema: schema for the resulting DataSlice
  overwrite_schema: if true, will overwrite schema attributes in the schema's
    corresponding db from the argument values.
  **kwargs: key-value pairs of object attributes where values are DataSlices
    or can be converted to DataSlices using kd.new.

Returns:
  data_slice.DataSlice
    )"""},
    {"uuobj", (PyCFunction)PyDataBag_uu_obj_factory,
     METH_FASTCALL | METH_KEYWORDS,
     "uuobj($self, /, seed='', **kwargs)\n"
     "--\n\n"
     R"""(Creates object(s) whose ids are uuid(s) with the provided attributes.

In order to create a different "Type" from the same arguments, use
`seed` key with the desired value, e.g.

kd.uuobj(seed='type_1', x=kd.slice([1, 2, 3]), y=kd.slice([4, 5, 6]))

and

kd.uuobj(seed='type_2', x=kd.slice([1, 2, 3]), y=kd.slice([4, 5, 6]))

have different ids.

Args:
  seed: (str) Allows different uuobj(s) to have different ids when created
    from the same inputs.
  **kwargs: key-value pairs of object attributes where values are DataSlices
    or can be converted to DataSlices using kd.new.

Returns:
  data_slice.DataSlice
    )"""},
    {"new_schema", (PyCFunction)PyDataBag_schema_factory,
     METH_FASTCALL | METH_KEYWORDS,
     "new_schema($self, /, **attrs)\n"
     "--\n\n"
     "Creates new schema object with given types of attrs."},
    {"uu_schema", (PyCFunction)PyDataBag_uu_schema_factory,
     METH_FASTCALL | METH_KEYWORDS,
     "uu_schema($self, /, seed='', **attrs)\n"
     "--\n\n"
     "Creates new uuschema from given types of attrs."},
    {"named_schema", (PyCFunction)PyDataBag_named_schema_factory,
     METH_FASTCALL | METH_KEYWORDS,
     "named_schema($self, name, /, **attrs)\n"
     "--\n\n"
     "Creates a named schema with ItemId derived only from its name."},
    {"_dict_shaped", (PyCFunction)PyDataBag_dict_shaped, METH_FASTCALL,
     "_dict_shaped($self, shape, items_or_keys, values, key_schema, "
     "value_schema, schema, itemid, /)\n"
     "--\n\n"
     "DataBag._dict_shaped"},
    {"_dict_like", (PyCFunction)PyDataBag_dict_like, METH_FASTCALL,
     "_dict_like($self, shape_and_mask_from, items_or_keys, values, "
     "key_schema, value_schema, schema, itemid, /)\n"
     "--\n\n"
     "DataBag._dict_like"},
    {"_list", (PyCFunction)PyDataBag_list, METH_FASTCALL,
     "_list($self, values, item_schema, schema, itemid, /)\n"
     "--\n\n"
     "DataBag._list"},
    {"list_schema", (PyCFunction)PyDataBag_list_schema,
     METH_FASTCALL | METH_KEYWORDS,
     "list_schema($self, /, item_schema)\n"
     "--\n\n"
     "Returns a list schema from the schema of the items"},
    {"dict_schema", (PyCFunction)PyDataBag_dict_schema,
     METH_FASTCALL | METH_KEYWORDS,
     "dict_schema($self, /, key_schema, value_schema)\n"
     "--\n\n"
     "Returns a dict schema from the schemas of the keys and values"},
    {"_list_shaped", (PyCFunction)PyDataBag_list_shaped, METH_FASTCALL,
     "_list_shaped($self, shape, values, item_schema, schema, itemid, /)\n"
     "--\n\n"
     "DataBag._list_shaped"},
    {"_list_like", (PyCFunction)PyDataBag_list_like, METH_FASTCALL,
     "_list_like($self, shape_and_mask_from, values, item_schema, schema, "
     "itemid, /)\n"
     "--\n\n"
     "DataBag._list_like"},
    {"_implode", (PyCFunction)PyDataBag_implode, METH_FASTCALL,
     "_implode($self, x, ndim, itemid, /)\n"
     "--\n\n"
     "DataBag._implode"},
    {"_concat_lists", (PyCFunction)PyDataBag_concat_lists, METH_FASTCALL,
     "_concat_lists($self, /, *lists)\n"
     "--\n\n"
     "DataBag._concat_lists"},
    {"_merge_inplace", (PyCFunction)PyDataBag_merge_inplace, METH_FASTCALL,
     "_merge_inplace($self, overwrite, allow_data_conflicts, "
     "allow_schema_conflicts, /, *bags)\n"
     "--\n\n"
     "DataBag._merge_inplace"},
    {"overwriting_merge_update",
     (PyCFunction)PyDataBag_overwriting_merge_update, METH_O,
     "overwriting_merge_update($self, other_db, /)\n"
     "--\n\n"
     R"""(Returns a new DataBag with the update from other_db.

  db.overwriting_merge_update(other_db) returns a DataBag tht can be passed
  instead of `other_db` to `merge_inplace` to get the same result.
  db.merge_inplace(other_db, allow_schema_conflicts=True).

  Notes about the returned DataBag:
  1. It may still contain data that is present in "self".
  2. It may lack schema information and so it couldn't be used directly.

  Args:
    other_db: DataBag to overwrite data and schema from.

  Returns:
    DataBag with the update from other_db.
)"""},
    {"adopt", (PyCFunction)PyDataBag_adopt, METH_O,
     "adopt($self, slice, /)\n"
     "--\n\n"
     R"""(Adopts all data reachable from the given slice into this DataBag.

Args:
  slice: DataSlice to adopt data from.

Returns:
  The DataSlice with this DataBag (including adopted data) attached.
)"""},
    {"adopt_stub", (PyCFunction)PyDataBag_adopt_stub, METH_O,
     "adopt_stub($self, slice, /)\n"
     "--\n\n"
     R"""(Copies the given DataSlice's schema stub into this DataBag.

The "schema stub" of a DataSlice is a subset of its schema (including embedded
schemas) that contains just enough information to support direct updates to
that DataSlice. See kd.stub() for more details.

Args:
  slice: DataSlice to extract the schema stub from.

Returns:
  The "stub" with this DataBag attached.
)"""},
    {"merge_fallbacks", PyDataBag_merge_fallbacks, METH_NOARGS,
     "merge_fallbacks($self, /)\n"
     "--\n\n"
     "Returns a new DataBag with all the fallbacks merged."},
    {"fork", (PyCFunction)PyDataBag_fork, METH_FASTCALL | METH_KEYWORDS,
     "fork($self, /, mutable=True)\n"
     "--\n\n"
     R"""(Returns a newly created DataBag with the same content as self.

Changes to either DataBag will not be reflected in the other.

Args:
  mutable: If true (default), returns a mutable DataBag. If false, the DataBag
    will be immutable.
Returns:
  data_bag.DataBag
)"""},
    {"_contents_repr", (PyCFunction)PyDataBag_contents_repr<DataBagToStr>,
     METH_FASTCALL | METH_KEYWORDS,
     "_contents_repr($self, /, *, triple_limit=1000)\n"
     "--\n\n"
     "Returns a string representation of the contents of this DataBag."},
    {"_data_triples_repr",
     (PyCFunction)PyDataBag_contents_repr<DataOnlyBagToStr>,
     METH_FASTCALL | METH_KEYWORDS,
     "_data_triples_repr($self, /, *, triple_limit=1000)\n"
     "--\n\n"
     "Returns a string representation of the contents of this DataBag, "
     "omitting schema contents"},
    {"_schema_triples_repr",
     (PyCFunction)PyDataBag_contents_repr<SchemaOnlyBagToStr>,
     METH_FASTCALL | METH_KEYWORDS,
     "_schema_triples_repr($self, /, *, triple_limit=1000)\n"
     "--\n\n"
     "Returns a string representation of the schema contents of this DataBag"},
    {"_from_proto", (PyCFunction)PyDataBag_from_proto, METH_FASTCALL,
     "_from_proto($self, message_list, extensions_list, itemid, schema, /)\n"
     "--\n\n"
     "Returns a DataSlice converted from a list of proto messages."},
    {"_schema_from_proto", (PyCFunction)PyDataBag_schema_from_proto,
     METH_FASTCALL,
     "_schema_from_proto($self, message_class, extensions, /)\n"
     "--\n\n"
     "Returns a schema DataItem converted from a proto message class."},
    {"get_approx_size", PyDataBag_get_approx_size, METH_NOARGS,
     "get_approx_size($self, /)\n"
     "--\n\n"
     "Returns approximate size of the DataBag in triples."},
    {"get_approx_byte_size", PyDataBag_get_approx_byte_size, METH_NOARGS,
     "get_approx_byte_size($self, /)\n"
     "--\n\n"
     "Returns approximate size of the DataBag in bytes."},
    {"is_empty", PyDataBag_is_empty, METH_NOARGS,
     "is_empty($self, /)\n"
     "--\n\n"
     "Returns True if the DataBag is empty."},
    {nullptr} /* sentinel */
};

PyTypeObject* absl_nullable g_py_data_bag_type = nullptr;  // Never freed.

void PyDataBag_dealloc(PyObject* self) {
  arolla::python::DCheckPyGIL();
  PyTypeObject* tp = Py_TYPE(self);
  DCHECK(tp->tp_flags & Py_TPFLAGS_HEAPTYPE);
  auto* self_qvalue = reinterpret_cast<arolla::python::PyQValueObject*>(self);
  auto& typed_value = self_qvalue->fields.typed_value;
  if (!arolla::UnsafeResetIfNotUnique(typed_value) &&
      typed_value.GetType() == arolla::GetQType<DataBagPtr>() &&
      !arolla::UnsafeIsUnique(typed_value.UnsafeAs<DataBagPtr>())) {
    if (self_qvalue->weakrefs != nullptr) {
      PyObject_ClearWeakRefs(self);
    }
    [[maybe_unused]] arolla::TypedValue dropped = std::move(typed_value);
  }
  DCHECK(g_py_data_bag_type != nullptr);
  g_py_data_bag_type->tp_base->tp_dealloc(self);
  Py_DECREF(tp);
}

// Creates and initializes PyTypeObject for Python DataBag class. Returns a new
// reference, or nullptr and sets a Python exception on failure.
PyTypeObject* absl_nullable CreatePyDataBagType() {
  arolla::python::DCheckPyGIL();
  ImportNativeProtoCasters();
  auto py_qvalue_type = arolla::python::PyObjectPtr::Own(
      reinterpret_cast<PyObject*>(arolla::python::PyQValueType()));
  if (py_qvalue_type == nullptr) {
    return nullptr;
  }
  PyType_Slot slots[] = {
      {Py_tp_base, py_qvalue_type.get()},
      {Py_tp_dealloc, (void*)PyDataBag_dealloc},
      {Py_tp_methods, kPyDataBag_methods},
      {0, nullptr},
  };

  PyType_Spec spec = {
      .name = "koladata.types.data_bag.DataBag",
      .flags = Py_TPFLAGS_DEFAULT,
      .slots = slots,
  };

  auto qvalue_subtype =
      arolla::python::PyObjectPtr::Own(PyType_FromSpec(&spec));
  if (qvalue_subtype == nullptr ||
      !arolla::python::RegisterPyQValueSpecializationByQType(
          arolla::GetQType<DataBagPtr>(), qvalue_subtype.get())) {
    return nullptr;
  }
  return reinterpret_cast<PyTypeObject*>(qvalue_subtype.release());
}

}  // namespace

bool InitPyDataBagType() {
  arolla::python::DCheckPyGIL();
  if (g_py_data_bag_type == nullptr) {
    g_py_data_bag_type = CreatePyDataBagType();
  }
  return g_py_data_bag_type != nullptr;
}

PyTypeObject* absl_nonnull PyDataBag_Type() {
  arolla::python::DCheckPyGIL();
  CHECK(g_py_data_bag_type != nullptr)
      << "InitPyDataBagType() has not been called";
  return g_py_data_bag_type;
}

PyObject* absl_nullable PyDataBagModule_exactly_equal(PyObject* /*module*/,
                                                      PyObject* const* args,
                                                      Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 2) {
    PyErr_Format(PyExc_ValueError,
                 "exactly_equal accepts exactly 2 arguments, got %d", nargs);
    return nullptr;
  }
  auto a = UnwrapDataBagPtr(args[0], "a");
  if (a == std::nullopt) {
    return nullptr;
  }
  auto b = UnwrapDataBagPtr(args[1], "b");
  if (b == std::nullopt) {
    return nullptr;
  }
  bool res = ((void)arolla::python::ReleasePyGIL(),
              DataBagComparison::ExactlyEqual(std::move(*a), std::move(*b)));
  return PyBool_FromLong(res);
}

PyObject* absl_nullable PyDataBagModule_content_equal(PyObject* /*module*/,
                                                      PyObject* const* args,
                                                      Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 2) {
    PyErr_Format(PyExc_ValueError,
                 "content_equal accepts exactly 2 arguments, got %d", nargs);
    return nullptr;
  }
  auto a = UnwrapDataBagPtr(args[0], "a");
  if (a == std::nullopt) {
    return nullptr;
  }
  auto b = UnwrapDataBagPtr(args[1], "b");
  if (b == std::nullopt) {
    return nullptr;
  }
  bool res = ((void)arolla::python::ReleasePyGIL(),
              DataBagComparison::ContentEqual(std::move(*a), std::move(*b)));
  return PyBool_FromLong(res);
}

}  // namespace koladata::python
