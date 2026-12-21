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
#include "py/koladata/base/py_conversions/to_py.h"

#include <Python.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include "absl/base/no_destructor.h"
#include "absl/base/nullability.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/container/inlined_vector.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/util/text.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/extract_utils.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/op_utils/abstract_visitor.h"
#include "koladata/internal/op_utils/vectorized_traverser.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/schema_utils.h"
#include "py/arolla/abc/py_qvalue.h"
#include "py/arolla/py_utils/py_utils.h"
#include "py/koladata/base/py_args.h"
#include "py/koladata/base/py_conversions/dataclasses_util.h"
#include "py/koladata/base/py_conversions/py_container_factory.h"
#include "py/koladata/base/to_py_object.h"
#include "py/koladata/base/wrap_utils.h"

namespace koladata::python {
namespace {

using arolla::python::PyObjectPtr;
using internal::DataItem;
using internal::DataSliceImpl;
using internal::ObjectId;

constexpr absl::string_view kSchemaNotSupportedError =
    "schema is not supported in to_py conversion";
constexpr absl::string_view kUnsupportedDictKeyError =
    "dict keys cannot be entities, lists, dicts, or schemas in to_py "
    "conversion";

absl::StatusOr<PyObjectPtr> WrapDataSliceWithErrorCheck(DataSlice&& ds) {
  PyObjectPtr result = PyObjectPtr::Own(WrapPyDataSlice(std::move(ds)));
  if (result == nullptr) {
    return arolla::python::StatusWithRawPyErr(absl::StatusCode::kInternal,
                                              "could not wrap DataSlice");
  }
  return result;
}

std::string PyObjectTypeName(PyObject* py_obj) {
  if (!PyType_Check(py_obj)) {
    return "<unknown>";
  }
  return ((PyTypeObject*)py_obj)->tp_name;
}

// Implementation of the "To Python" visitor.
// This visitor should be used to traverse DataSlice and convert it to a
// Python object. After traversing, one can call
// `PyObjectFromDataSlice(ds, visitor->GetItemToPyConverter())`
// to get the Python object corresponding to the root DataItem.
class ToPyVisitor : public internal::AbstractVisitor {
 public:
  // `obj_factory` is used for objects/entities without a target class; if null,
  // `types.SimpleNamespace` is used. `dict_factory` is used for dicts without a
  // target class; if null, plain dicts are used.
  ToPyVisitor(bool include_missing_attrs,
              const absl::flat_hash_set<ObjectId>& objects_not_to_convert,
              DataBagPtr db, internal::DataBagImpl::FallbackSpan fallback_span,
              std::optional<DataClassesUtil::FieldTypeDescriptor>
                  output_class_descriptor,
              DataClassesUtil dataclasses_util,
              const PyKeyValueFactory* absl_nullable dict_factory,
              const PyKeyValueFactory* absl_nullable obj_factory)
      : include_missing_attrs_(include_missing_attrs),
        objects_not_to_convert_(objects_not_to_convert),
        dataclasses_util_(std::move(dataclasses_util)),
        db_(std::move(db)),
        fallback_span_(fallback_span),
        output_class_descriptor_(std::move(output_class_descriptor)),
        dict_factory_(dict_factory),
        obj_factory_(obj_factory) {}

  ItemToPyConverter GetItemToPyConverter() {
    return [&](const DataItem& item) -> absl::StatusOr<PyObjectPtr> {
      return GetConvertedPyObjectOrCreatePrimitive(item,
                                                   output_class_descriptor_);
    };
  }

  // Returns the synthetic ObjectId token registered during PrevisitSlice for
  // ITEMID values, so Visit* distinguishes ITEMIDs from entities, lists, or
  // dicts sharing the same ObjectId without per-item schema lookups.
  absl::StatusOr<DataItem> GetValue(const DataItem& item,
                                    const DataItem& schema) final {
    if (!schema.is_itemid_schema() || !item.holds_value<ObjectId>()) {
      return item;
    }
    if (auto it = itemid_to_token_.find(item.value<ObjectId>());
        it != itemid_to_token_.end()) {
      return DataItem(it->second);
    }
    return item;
  }

  absl::StatusOr<DataSliceImpl> GetValues(const DataSliceImpl& items,
                                          const DataItem& schema) final {
    if (itemid_to_token_.empty() || !schema.is_itemid_schema()) {
      return items;
    }
    return AbstractVisitor::GetValues(items, schema);
  }

  absl::StatusOr<DataSliceImpl> GetValues(const DataSliceImpl& items,
                                          const DataSliceImpl& schemas) final {
    if (itemid_to_token_.empty()) {
      return items;
    }
    return AbstractVisitor::GetValues(items, schemas);
  }

  // Computes and stores the target class for `item` reached from `from_item`
  // by `transition_key` when `output_class_descriptor_` is set. Returns false
  // if the field does not exist in the output class (the subtree is pruned).
  absl::StatusOr<bool> FindAndStoreClass(
      const DataItem& from_item,
      const std::optional<TransitionKey>& transition_key, const DataItem& item,
      bool skip_class_tracking) {
    if (!output_class_descriptor_.has_value()) {
      return true;
    }

    const ObjectId& object_id = item.value<ObjectId>();
    if (!transition_key.has_value() ||
        transition_key->type == TransitionType::kSliceItem) {
      // Root case; take the output object as is.
      if (skip_class_tracking) {
        return true;
      }
      converted_object_cache_[object_id].target_class =
          output_class_descriptor_->type;
      return true;
    }

    DCHECK_NE(transition_key->type, TransitionType::kDictKey);
    std::optional<absl::string_view> attr_name =
        GetTransitionAttrName(*transition_key);
    if (!attr_name.has_value()) {
      // Other transition types (e.g. kSchemaAttributeName, kObjectSchema,
      // kSchema, etc.) do not correspond to attributes in Python dataclasses.
      return true;
    }

    ASSIGN_OR_RETURN(PyObject * parent_class,
                     GetCachedTargetClass(from_item.value<ObjectId>()));

    ASSIGN_OR_RETURN(
        std::optional<DataClassesUtil::FieldTypeDescriptor> field_type,
        GetChildClass(parent_class, *attr_name));
    if (!field_type.has_value()) {
      return false;
    }
    if (skip_class_tracking) {
      return true;
    }
    ConvertedObjectEntry& entry = converted_object_cache_[object_id];
    if (entry.target_class == nullptr) {
      entry.target_class = std::move(field_type->type);
    } else if (entry.target_class.get() != field_type->type.get()) {
      return absl::InternalError(absl::StrFormat(
          "same object is reached with different classes: %s and %s",
          PyObjectTypeName(entry.target_class.get()),
          PyObjectTypeName(field_type->type.get())));
    }

    return true;
  }

  // Returns a slice of tokens aligned with `ds`: a missing token skips further
  // traversal of that item, while a present token continues traversal and is
  // passed as `from_item` to PrevisitItem of its children. All traversed items
  // share the same token, since it is only used to look up the parent's Python
  // class (identical for items previsited together).
  absl::StatusOr<DataSliceImpl> PrevisitSlice(
      const DataSliceImpl& ds, const DataItem& schema,
      const std::optional<TransitionKey>& transition_key,
      const DataItem& parent_token) final {
    arolla::python::YieldPyGIL();
    if (schema.is_itemid_schema()) {
      RETURN_IF_ERROR(
          PrevisitItemIdSlice(ds, schema, transition_key, parent_token));
      return DataSliceImpl::CreateEmptyAndUnknownType(ds.size());
    }
    if (transition_key.has_value()) {
      if (transition_key->type == TransitionType::kSchemaAttributeName &&
          schema == schema::kObject) {
        // The `ds` is schema_metadata for `parent_token`.
        return DataSliceImpl::CreateEmptyAndUnknownType(ds.size());
      }
      if (transition_key->type == TransitionType::kDictKey) {
        return absl::InvalidArgumentError(kUnsupportedDictKeyError);
      }
    }
    ASSIGN_OR_RETURN(const bool as_data_item, IsAsDataItemSchema(schema));
    if (!output_class_descriptor_.has_value() &&
        objects_not_to_convert_.empty() && !as_data_item &&
        !has_as_data_item_objects_) {
      return internal::SameTokenForAllObjects(ds);
    }
    return internal::SameTokenForObjectsIf(
        ds, [&](int64_t, const DataItem& item) {
          return PrevisitItem(parent_token, transition_key, item, schema,
                              as_data_item);
        });
  }

  absl::StatusOr<DataSliceImpl> PrevisitObjectSchemas(
      const DataSliceImpl& objects, const DataSliceImpl& schemas,
      const DataItem& token) final {
    arolla::python::YieldPyGIL();
    const std::optional<TransitionKey> transition_key =
        TransitionKey{.type = TransitionType::kObjectSchema};
    return internal::SameTokenForObjectsIf(
        objects,
        [&](int64_t i, const DataItem& object) -> absl::StatusOr<bool> {
          const DataItem schema = schemas[i];
          ASSIGN_OR_RETURN(const bool as_data_item, IsAsDataItemSchema(schema));
          return PrevisitItem(token, transition_key, object, schema,
                              as_data_item);
        });
  }

  absl::Status VisitList(const DataItem& list, const DataItem& schema,
                         bool is_object_schema,
                         const internal::DataSliceImpl& items) final {
    RETURN_IF_ERROR(CheckNotAsDataItemObject(list));
    const ObjectId list_id = list.value<ObjectId>();
    PyObject* target_class = LookupTargetClass(list_id);
    ASSIGN_OR_RETURN(
        std::optional<DataClassesUtil::FieldTypeDescriptor> item_class,
        GetChildClass(target_class, schema::kListItemsSchemaAttr));
    absl::InlinedVector<PyObjectPtr, 16> py_items;
    py_items.reserve(items.size());
    for (const DataItem& item : items) {
      ASSIGN_OR_RETURN(PyObjectPtr py_item,
                       GetConvertedPyObjectOrCreatePrimitive(item, item_class));
      py_items.push_back(std::move(py_item));
    }
    return BuildPySequence(converted_object_cache_[list_id].obj, target_class,
                           py_items);
  }

  absl::Status VisitDict(const DataItem& dict, const DataItem& schema,
                         bool is_object_schema, const DataSliceImpl& keys,
                         const DataSliceImpl& values) final {
    RETURN_IF_ERROR(CheckNotAsDataItemObject(dict));

    const ObjectId dict_id = dict.value<ObjectId>();
    PyObject* target_class = LookupTargetClass(dict_id);

    DCHECK_EQ(keys.size(), values.size());

    ASSIGN_OR_RETURN(const PyKeyValueFactory* factory,
                     GetKeyValueFactory(dict, target_class));

    if (!factory->requires_string_keys()) {
      ASSIGN_OR_RETURN(
          std::optional<DataClassesUtil::FieldTypeDescriptor> dict_keys_class,
          GetChildClass(target_class, schema::kDictKeysSchemaAttr));
      ASSIGN_OR_RETURN(
          std::optional<DataClassesUtil::FieldTypeDescriptor> dict_values_class,
          GetChildClass(target_class, schema::kDictValuesSchemaAttr));
      // DType keys under OBJECT schema are filtered out before PrevisitSlice,
      // so reject them here (checking IsAllMissing handles SubSlice retaining
      // empty variant arrays from sibling dicts in the same batch).
      RETURN_IF_ERROR(keys.VisitValues([&](const auto& array) -> absl::Status {
        using T = typename std::decay_t<decltype(array)>::base_type;
        if constexpr (std::is_same_v<T, schema::DType>) {
          if (!array.IsAllMissing()) {
            return absl::InvalidArgumentError(kUnsupportedDictKeyError);
          }
        }
        return absl::OkStatus();
      }));

      absl::InlinedVector<PyObjectPtr, 16> py_keys_owned;
      py_keys_owned.reserve(keys.size());
      absl::InlinedVector<PyObject*, 16> py_keys;
      py_keys.reserve(keys.size());
      absl::InlinedVector<PyObjectPtr, 16> py_values;
      py_values.reserve(keys.size());
      for (size_t item_i = 0; item_i < keys.size(); ++item_i) {
        ASSIGN_OR_RETURN(PyObjectPtr py_key,
                         GetConvertedPyObjectOrCreatePrimitive(
                             keys[item_i], dict_keys_class));
        ASSIGN_OR_RETURN(PyObjectPtr py_value,
                         GetConvertedPyObjectOrCreatePrimitive(
                             values[item_i], dict_values_class));
        py_keys.push_back(py_key.get());
        py_keys_owned.push_back(std::move(py_key));
        py_values.push_back(std::move(py_value));
      }
      return factory->Build(converted_object_cache_[dict_id].obj, py_keys,
                            py_values);
    }
    // Keys are passed as attributes/kwargs (e.g. dataclass or SimpleNamespace);
    // delegate to VisitObjectImpl.
    DCHECK(output_class_descriptor_.has_value());
    absl::InlinedVector<absl::string_view, 16> attr_names(keys.size());
    absl::InlinedVector<DataItem, 16> attr_values(keys.size());
    if (keys.size() > 0) {
      // Locate the Text array via VisitValues instead of values<Text>(), since
      // SubSlice can retain empty variant arrays from sibling dicts in the same
      // batch.
      const arolla::DenseArray<arolla::Text>* keys_text = nullptr;
      keys.VisitValues([&](const auto& array) {
        if constexpr (std::is_same_v<std::decay_t<decltype(array)>,
                                     arolla::DenseArray<arolla::Text>>) {
          keys_text = &array;
        }
      });
      if (keys_text == nullptr || !keys_text->IsAllPresent()) {
        return absl::InvalidArgumentError(
            "dict keys must be strings when converting dict to dataclass");
      }
      for (size_t i = 0; i < keys.size(); ++i) {
        attr_names[i] = keys_text->values[i];
        attr_values[i] = values[i];
      }
    }
    return VisitObjectImpl(dict, attr_names, attr_values);
  }

  // Returns the class of the child `child_name` of the Python class
  // `parent_class`: of a field, or, for the special names
  // `schema::kListItemsSchemaAttr`, `schema::kDictKeysSchemaAttr` and
  // `schema::kDictValuesSchemaAttr`, of the items / keys / values of a list or
  // dict class (see `DataClassesUtil::GetClassFieldType`).
  // If `parent_class` is null (no output class), returns nullopt.
  absl::StatusOr<std::optional<DataClassesUtil::FieldTypeDescriptor>>
  GetChildClass(PyObject* absl_nullable parent_class,
                absl::string_view child_name) {
    if (parent_class == nullptr) {
      return std::nullopt;
    }
    if (Py_IsNone(parent_class)) {
      // Children of an untyped (`Any`) parent are untyped as well.
      return DataClassesUtil::FieldTypeDescriptor{
          .type = PyObjectPtr::NewRef(Py_None), .is_optional = true};
    }

    auto [it, inserted] =
        classes_by_path_.try_emplace({parent_class, std::string(child_name)});
    if (inserted) {
      // Note: on error the conversion fails, so the empty entry is never used.
      ASSIGN_OR_RETURN(it->second,
                       dataclasses_util_.GetClassFieldType(
                           PyObjectPtr::NewRef(parent_class), child_name));
    }
    return it->second;
  }

  absl::Status VisitObject(const DataItem& object, const DataItem& schema,
                           bool is_object_schema,
                           absl::Span<const absl::string_view> attr_names,
                           absl::Span<const DataItem> attr_values) final {
    RETURN_IF_ERROR(CheckNotAsDataItemObject(object));
    if (!object.is_entity()) {
      absl::string_view item_kind = object.is_list()     ? "a list"
                                    : object.is_dict()   ? "a dict"
                                    : object.is_schema() ? "a schema"
                                                         : "an unexpected item";
      return absl::InvalidArgumentError(absl::StrFormat(
          "the item %v is %s, but its schema %v is an entity schema; probably, "
          "the DataBag does not contain the full schema",
          object, item_kind, schema));
    }
    return VisitObjectImpl(object, attr_names, attr_values);
  }

  absl::Status VisitObjectImpl(const DataItem& object,
                               absl::Span<const absl::string_view> attr_names,
                               absl::Span<const DataItem> attr_values) {
    DCHECK_EQ(attr_names.size(), attr_values.size());

    arolla::python::YieldPyGIL();
    const ObjectId object_id = object.value<ObjectId>();
    PyObject* target_class = LookupTargetClass(object_id);
    ASSIGN_OR_RETURN(const PyKeyValueFactory* factory,
                     GetKeyValueFactory(object, target_class));

    absl::InlinedVector<PyObject*, 16> py_names;
    py_names.reserve(attr_names.size());
    absl::InlinedVector<PyObjectPtr, 16> py_values;
    py_values.reserve(attr_names.size());
    auto add_attr = [&](absl::string_view attr_name,
                        PyObjectPtr py_value) -> absl::Status {
      ASSIGN_OR_RETURN(PyObject * py_name,
                       dataclasses_util_.GetPyStr(attr_name));
      py_names.push_back(py_name);
      py_values.push_back(std::move(py_value));
      return absl::OkStatus();
    };

    const bool has_concrete_type =
        target_class != nullptr && !Py_IsNone(target_class);
    if (!has_concrete_type) {
      // Sort attribute names to ensure deterministic order.
      // TODO: Sort attribute names for concrete output classes
      // (e.g. SimpleNamespace) as well.
      absl::InlinedVector<size_t, 16> indices(attr_names.size());
      std::iota(indices.begin(), indices.end(), 0);
      std::sort(indices.begin(), indices.end(), [&](size_t a, size_t b) {
        return attr_names[a] < attr_names[b];
      });
      for (size_t i : indices) {
        if (!include_missing_attrs_ && !attr_values[i].has_value()) {
          continue;
        }
        ASSIGN_OR_RETURN(PyObjectPtr py_value,
                         GetConvertedPyObjectOrCreatePrimitive(attr_values[i],
                                                               std::nullopt));
        RETURN_IF_ERROR(add_attr(attr_names[i], std::move(py_value)));
      }
    } else {
      for (size_t i = 0; i < attr_names.size(); ++i) {
        absl::string_view attr_name = attr_names[i];
        const DataItem& attr_value = attr_values[i];

        ASSIGN_OR_RETURN(
            std::optional<DataClassesUtil::FieldTypeDescriptor> attr_class,
            GetChildClass(target_class, attr_name));
        if (!attr_class.has_value()) {
          continue;  // no field with this name in the class
        }
        if (!attr_value.has_value()) {
          if (!attr_class->is_optional) {
            return absl::InvalidArgumentError(absl::StrFormat(
                "field cannot have missing values: %s", attr_name));
          }
          RETURN_IF_ERROR(add_attr(attr_name, PyObjectPtr::NewRef(Py_None)));
          continue;
        }
        ASSIGN_OR_RETURN(PyObjectPtr py_value,
                         GetConvertedPyObjectOrCreatePrimitive(
                             attr_value, std::move(attr_class)));
        RETURN_IF_ERROR(add_attr(attr_name, std::move(py_value)));
      }
    }
    return factory->Build(converted_object_cache_[object_id].obj, py_names,
                          py_values);
  }

  absl::Status VisitSchema(const DataItem& item, const DataItem& schema,
                           bool is_object_schema,
                           absl::Span<const absl::string_view> attr_names,
                           absl::Span<const DataItem> attr_schema) final {
    // Visitor has to implement this method, but we don't need it, so leave it
    // as a no-op.
    return absl::OkStatus();
  }

 private:
  // Maps a data transition key to the child attribute name used by
  // `GetChildClass`, or returns nullopt for non-data transitions (e.g.
  // kSchemaAttributeName, kObjectSchema, kSchema).
  static std::optional<absl::string_view> GetTransitionAttrName(
      const TransitionKey& key) {
    switch (key.type) {
      case TransitionType::kAttributeName:
        DCHECK(key.value.holds_value<arolla::Text>());
        return key.value.value<arolla::Text>().view();
      case TransitionType::kListItem:
        return schema::kListItemsSchemaAttr;
      case TransitionType::kDictKey:
        return schema::kDictKeysSchemaAttr;
      case TransitionType::kDictValue:
        return key.value.holds_value<arolla::Text>()
                   ? key.value.value<arolla::Text>().view()
                   : schema::kDictValuesSchemaAttr;
      default:
        return std::nullopt;
    }
  }

  // Validates `output_class` compatibility for an ITEMID slice and registers
  // fresh synthetic ObjectId tokens for its present items in `itemid_to_token_`
  // and `converted_object_cache_` (never colliding with input ObjectIds).
  absl::Status PrevisitItemIdSlice(
      const DataSliceImpl& ds, const DataItem& schema,
      const std::optional<TransitionKey>& transition_key,
      const DataItem& parent_token) {
    // Root ITEMID slices are handled directly in ToPyImplInternal.
    DCHECK(transition_key.has_value() &&
           transition_key->type != TransitionType::kSliceItem);
    if (output_class_descriptor_.has_value()) {
      std::optional<absl::string_view> attr_name =
          GetTransitionAttrName(*transition_key);
      if (!attr_name.has_value()) {
        // Non-data transition (e.g. schema metadata); not converted in Visit*.
        return absl::OkStatus();
      }
      ASSIGN_OR_RETURN(PyObject * parent_class,
                       GetCachedTargetClass(parent_token.value<ObjectId>()));
      if (transition_key->type == TransitionType::kDictKey &&
          !Py_IsNone(parent_class)) {
        ASSIGN_OR_RETURN(const PyKeyValueFactory* parent_factory,
                         GetOrCreateTargetClassFactory(parent_class));
        if (parent_factory->requires_string_keys()) {
          // Defer to VisitDict's non-string-key error for dataclass target.
          return absl::OkStatus();
        }
      }
      ASSIGN_OR_RETURN(
          std::optional<DataClassesUtil::FieldTypeDescriptor> field_type,
          GetChildClass(parent_class, *attr_name));
      if (!field_type.has_value()) {
        // Ignored field in output_class; skip registration.
        return absl::OkStatus();
      }
      if (HasConcreteType(field_type)) {
        return absl::InvalidArgumentError(
            "itemid is only supported with Any output type");
      }
    }
    absl::Status status;
    ds.values<ObjectId>().ForEachPresent([&](int64_t, ObjectId orig_id) {
      if (!status.ok()) {
        return;
      }
      auto [it, inserted] = itemid_to_token_.try_emplace(orig_id);
      if (inserted) {
        ObjectId token = internal::AllocateSingleObject();
        status = CacheLeafDataItem(DataItem(orig_id), schema, /*db=*/nullptr,
                                   converted_object_cache_[token].obj);
        it->second = token;
      }
    });
    return status;
  }

  // Wraps `item` with `schema` and `db` as a Python `DataItem` and stores it
  // in `cached_obj` if not already populated. Used for unconverted leaf items
  // (`max_depth`, `__to_py_as_data_item__`, and `ITEMID`).
  absl::Status CacheLeafDataItem(const DataItem& item, const DataItem& schema,
                                 const DataBagPtr& db,
                                 PyObjectPtr& cached_obj) {
    if (cached_obj != nullptr) {
      return absl::OkStatus();
    }
    ASSIGN_OR_RETURN(DataSlice ds, DataSlice::Create(item, schema, db));
    ASSIGN_OR_RETURN(cached_obj, WrapDataSliceWithErrorCheck(std::move(ds)));
    return absl::OkStatus();
  }

  // Returns the cached factory for a concrete non-list `target_class`,
  // creating and caching it if needed.
  absl::StatusOr<const PyKeyValueFactory* absl_nonnull>
  GetOrCreateTargetClassFactory(PyObject* absl_nonnull target_class) {
    auto [it, inserted] = factory_by_target_class_.try_emplace(target_class);
    if (inserted) {
      ASSIGN_OR_RETURN(it->second,
                       PyKeyValueFactory::ForTargetClass(target_class));
    }
    return it->second.get();
  }

  // Returns the factory for converting a non-list `item` (dict or entity).
  absl::StatusOr<const PyKeyValueFactory* absl_nonnull> GetKeyValueFactory(
      const DataItem& item, PyObject* absl_nullable target_class) {
    if (target_class != nullptr && !Py_IsNone(target_class)) {
      ASSIGN_OR_RETURN(const PyKeyValueFactory* factory,
                       GetOrCreateTargetClassFactory(target_class),
                       _.SetPrepend()
                           << "value is "
                           << (item.is_dict() ? "a dict" : "an entity")
                           << ", but ");
      return factory;
    }
    if (item.is_dict()) {
      return dict_factory_ != nullptr ? dict_factory_
                                      : PyKeyValueFactory::Dict();
    }
    if (!item.is_entity()) {
      return absl::InternalError(
          "expected an entity or dict when creating a factory");
    }
    return obj_factory_ != nullptr ? obj_factory_
                                   : PyKeyValueFactory::SimpleNamespace();
  }

  // Tracks `output_class` target classes, caches unconverted leaves
  // (`max_depth` and `__to_py_as_data_item__`), and validates schema conflicts
  // before children are traversed. Containers themselves are not allocated here
  // — they are constructed in `Visit*` (or lazily in
  // `GetConvertedPyObjectOrCreatePrimitive` on cycle back-edges).
  //
  // Returns false if the item should not be converted. Visit* methods will
  // not be called for this item. And the item would not be traversed further.
  absl::StatusOr<bool> PrevisitItem(
      const DataItem& from_item,
      const std::optional<TransitionKey>& transition_key, const DataItem& item,
      const DataItem& schema, bool as_data_item) {
    if (!item.holds_value<ObjectId>()) {
      return true;
    }

    const ObjectId& object_id = item.value<ObjectId>();
    const bool should_not_be_converted =
        !objects_not_to_convert_.empty() &&
        objects_not_to_convert_.contains(object_id);
    const bool skip_class_tracking = should_not_be_converted || as_data_item ||
                                     IsAsDataItemObject(object_id);
    ASSIGN_OR_RETURN(bool should_traverse,
                     FindAndStoreClass(from_item, transition_key, item,
                                       skip_class_tracking));
    if (!should_traverse) {
      return false;
    }

    if (should_not_be_converted) {
      RETURN_IF_ERROR(CacheLeafDataItem(
          item, schema, db_, converted_object_cache_[object_id].obj));
      // This ItemId will not be further traversed.
      return false;
    }
    if (as_data_item) {
      ConvertedObjectEntry& entry = converted_object_cache_[object_id];
      if (entry.obj != nullptr) {
        DCHECK(arolla::python::IsPyQValueInstance(entry.obj.get()));
        if (UnsafeDataSliceRef(entry.obj.get()).GetSchemaImpl() != schema) {
          return MultipleSchemasError(item);
        }
        return false;
      }
      RETURN_IF_ERROR(CacheLeafDataItem(item, schema, db_, entry.obj));
      has_as_data_item_objects_ = true;
      return false;
    }
    // ITEMID slices return early in PrevisitSlice, and PrevisitObjectSchemas
    // only passes concrete object schemas (never kItemId).
    DCHECK(!schema.is_itemid_schema());
    if (schema.is_struct_schema()) {
      RETURN_IF_ERROR(CheckNotAsDataItemObject(item));
      // Validate `target_class` before child traversal (so errors report the
      // dict/entity kind rather than `GetChildClass`'s generic message) and
      // after `as_data_item` filtering.
      if (PyObject* target_class = LookupTargetClass(object_id);
          target_class != nullptr && !Py_IsNone(target_class) &&
          (item.is_entity() || item.is_dict())) {
        RETURN_IF_ERROR(GetKeyValueFactory(item, target_class).status());
      }
    }
    return true;
  }

  PyObject* absl_nullable LookupConvertedPyObject(
      const ObjectId& object_id) const {
    const auto it = converted_object_cache_.find(object_id);
    return it != converted_object_cache_.end() ? it->second.obj.get() : nullptr;
  }

  PyObject* absl_nullable LookupTargetClass(const ObjectId& object_id) const {
    if (!output_class_descriptor_.has_value()) {
      return nullptr;
    }
    const auto it = converted_object_cache_.find(object_id);
    return it != converted_object_cache_.end() ? it->second.target_class.get()
                                               : nullptr;
  }

  absl::StatusOr<PyObject* absl_nonnull> GetCachedTargetClass(
      const ObjectId& object_id) const {
    PyObject* target_class = LookupTargetClass(object_id);
    if (target_class == nullptr) {
      return absl::InternalError(
          "item holds an object id, but its class is not found in cache; "
          "probably, it was not pre-visited");
    }
    return target_class;
  }

  // If `item` holds an ObjectId, returns its cached Python object — lazily
  // allocating an empty container on cycle back-edges if it has not been
  // visited yet. Otherwise, returns a new Python primitive for it.
  absl::StatusOr<PyObjectPtr> GetConvertedPyObjectOrCreatePrimitive(
      const DataItem& item,
      const std::optional<DataClassesUtil::FieldTypeDescriptor>& field_type) {
    if (!item.holds_value<ObjectId>()) {
      return PyObjectFromDataItem(item, DataItem(), db_, field_type);
    }
    const ObjectId object_id = item.value<ObjectId>();
    if (PyObject* obj = LookupConvertedPyObject(object_id); obj != nullptr) {
      return PyObjectPtr::NewRef(obj);
    }
    if (item.is_schema()) {
      return absl::InvalidArgumentError(kSchemaNotSupportedError);
    }
    // Not yet visited: this is a circular reference back-edge (or direct
    // self-reference) to an ancestor container. Pre-allocate an empty container
    // now so the child can reference it; the ancestor's `Visit*` will populate
    // it in place.
    ConvertedObjectEntry& entry = converted_object_cache_[object_id];
    if (item.is_list()) {
      ASSIGN_OR_RETURN(entry.obj,
                       PreallocatePySequence(entry.target_class.get()));
    } else {
      ASSIGN_OR_RETURN(const PyKeyValueFactory* factory,
                       GetKeyValueFactory(item, entry.target_class.get()));
      ASSIGN_OR_RETURN(entry.obj, factory->Preallocate());
    }
    if (entry.obj == nullptr) {
      return absl::InvalidArgumentError(
          "circular reference is not supported when converting to an immutable "
          "type (such as tuple), a type with a custom __new__ or metaclass "
          "__call__, or a custom dict_factory/obj_factory");
    }
    return PyObjectPtr::NewRef(entry.obj.get());
  }

  static absl::Status MultipleSchemasError(const DataItem& item) {
    return absl::InvalidArgumentError(
        absl::StrFormat("multiple schemas found for object %v", item));
  }

  // Must only be called for objects not in `objects_not_to_convert_`.
  bool IsAsDataItemObject(const ObjectId& object_id) const {
    DCHECK(!objects_not_to_convert_.contains(object_id));
    if (!has_as_data_item_objects_) {
      return false;
    }
    PyObject* obj = LookupConvertedPyObject(object_id);
    return obj != nullptr && arolla::python::IsPyQValueInstance(obj);
  }

  absl::Status CheckNotAsDataItemObject(const DataItem& item) const {
    if (IsAsDataItemObject(item.value<ObjectId>())) {
      return MultipleSchemasError(item);
    }
    return absl::OkStatus();
  }

  absl::StatusOr<bool> IsAsDataItemSchema(const DataItem& schema) {
    if (!schema.is_struct_schema() || schema.is_implicit_schema()) {
      return false;
    }
    auto [it, inserted] =
        as_data_item_schema_cache_.try_emplace(schema.value<ObjectId>(), false);
    if (!inserted) {
      return it->second;
    }
    ASSIGN_OR_RETURN(DataItem metadata,
                     db_->GetImpl().GetSchemaAttrAllowMissing(
                         schema, schema::kSchemaMetadataAttr, fallback_span_));
    if (metadata.holds_value<ObjectId>()) {
      ASSIGN_OR_RETURN(DataItem flag, db_->GetImpl().GetAttr(
                                          metadata, kMetadataToPyAsDataItemAttr,
                                          fallback_span_));
      it->second = flag.holds_value<bool>() && flag.value<bool>();
    }
    return it->second;
  }

  // Per-ObjectId state shared across the pre-visit and post-order visit phases.
  //
  // Note: `PrevisitItem` may run more than once for the same ObjectId (for
  // example, via `PrevisitSlice` with `OBJECT` schema and then
  // `PrevisitObjectSchemas` with its concrete schema) and may insert an entry
  // with `target_class` set before `obj` is created. Cache-hit checks for
  // whether the Python object has already been created must therefore test
  // `entry.obj != nullptr` rather than key presence in
  // `converted_object_cache_`.
  struct ConvertedObjectEntry {
    // The converted Python object for this ObjectId:
    //  - Populated during pre-visit (`PrevisitItem` / `PrevisitItemIdSlice`)
    //    for leaf pass-throughs (`objects_not_to_convert_`,
    //    `__to_py_as_data_item__`, and `ITEMID`).
    //  - Otherwise constructed during `Visit*` (or lazily via `Preallocate()`
    //    in `GetConvertedPyObjectOrCreatePrimitive` on circular reference
    //    back-edges, then populated in place by `Visit*`).
    arolla::python::PyObjectPtr absl_nullable obj;
    // Target Python class resolved from `output_class` during
    // `FindAndStoreClass` (`Py_None` for `Any` or unannotated fields, or null
    // when `output_class` is not in effect / not yet resolved). Used both to
    // detect conflicting target classes when the same ObjectId is reached via
    // multiple paths and to guide attribute/item conversion during `Visit*`.
    arolla::python::PyObjectPtr absl_nullable target_class;
  };
  absl::flat_hash_map<ObjectId, ConvertedObjectEntry> converted_object_cache_;
  absl::flat_hash_map<ObjectId, ObjectId> itemid_to_token_;
  absl::flat_hash_map<ObjectId, bool> as_data_item_schema_cache_;

  // Factories for non-list target classes. Keys are borrowed references kept
  // alive by `converted_object_cache_`.
  absl::flat_hash_map<PyObject*, std::unique_ptr<PyKeyValueFactory>>
      factory_by_target_class_;
  // Cache for Python classes that are accessed by path.
  // It is used to avoid looking up the same path multiple times for the same
  // Python class.
  // P.ex. for
  // class Obj1:
  //  obj2: Obj2
  //  obj3: Obj3
  // classes_by_path_ will be:
  // { (Obj1, 'obj2'): Obj2, (Obj1, 'obj3'): Obj3 }
  absl::flat_hash_map<std::pair<PyObject*, std::string>,
                      std::optional<DataClassesUtil::FieldTypeDescriptor>>
      classes_by_path_;

  bool include_missing_attrs_ = false;
  bool has_as_data_item_objects_ = false;
  // Ids of leaf DataItems, which will remain as DataItems and not be
  // converted to Python objects.
  const absl::flat_hash_set<ObjectId>& objects_not_to_convert_;

  DataClassesUtil dataclasses_util_;
  DataBagPtr db_;
  internal::DataBagImpl::FallbackSpan fallback_span_;
  std::optional<DataClassesUtil::FieldTypeDescriptor> output_class_descriptor_;
  const PyKeyValueFactory* absl_nullable dict_factory_;
  const PyKeyValueFactory* absl_nullable obj_factory_;
};

PyObject* absl_nullable ToPyImplInternal(
    const DataSlice& ds, DataBagPtr bag, bool include_missing_attrs,
    const absl::flat_hash_set<ObjectId>& leaf_ids,
    PyObject* absl_nonnull output_class,
    const PyKeyValueFactory* absl_nullable dict_factory,
    const PyKeyValueFactory* absl_nullable obj_factory) {
  DataClassesUtil dataclasses_util;
  std::optional<DataClassesUtil::FieldTypeDescriptor> output_class_descriptor;
  if (output_class != Py_None) {
    ASSIGN_OR_RETURN(
        output_class_descriptor,
        dataclasses_util.MaybeDecayOptional(PyObjectPtr::NewRef(output_class)),
        arolla::python::SetPyErrFromStatus(_));
  }
  if (ds.IsEmpty() || bag == nullptr || ds.GetSchemaImpl().is_itemid_schema() ||
      GetNarrowedSchema(ds).is_primitive_schema()) {
    ASSIGN_OR_RETURN(
        PyObjectPtr res,
        PyObjectFromDataSlice(
            ds.GetSchemaImpl().is_itemid_schema() ? ds.WithBag(nullptr) : ds,
            /*optional_converter=*/nullptr, std::move(output_class_descriptor)),
        arolla::python::SetPyErrFromStatus(_));
    return res.release();
  }
  const DataSlice& schema = ds.GetSchema();
  DCHECK(bag != nullptr);

  FlattenFallbackFinder fb_finder(*bag);
  const internal::DataBagImpl::FallbackSpan fallback_span =
      fb_finder.GetFlattenFallbacks();
  // We use original DataBag in ToPyVisitor.
  std::shared_ptr<ToPyVisitor> visitor = std::make_shared<ToPyVisitor>(
      include_missing_attrs, leaf_ids, bag, fallback_span,
      std::move(output_class_descriptor), std::move(dataclasses_util),
      dict_factory, obj_factory);
  // We use extracted DataBag for traversal.
  internal::VectorizedTraverser traverse_op(bag->GetImpl(), fallback_span,
                                            visitor);

  RETURN_IF_ERROR(ds.VisitImpl([&]<class T>(const T& impl) -> absl::Status {
    if constexpr (std::is_same_v<T, DataItem>) {
      DataSliceImpl ds_impl = DataSliceImpl::Create(/*size=*/1, impl);
      RETURN_IF_ERROR(traverse_op.TraverseSlice(ds_impl, schema.item()));
    } else {
      RETURN_IF_ERROR(traverse_op.TraverseSlice(impl, schema.item()));
    }
    return absl::OkStatus();
  })).With(arolla::python::SetPyErrFromStatus);

  ASSIGN_OR_RETURN(PyObjectPtr res,
                   PyObjectFromDataSlice(ds, visitor->GetItemToPyConverter()),
                   arolla::python::SetPyErrFromStatus(_));
  return res.release();
}

PyObject* absl_nullable ToPyImpl(
    const DataSlice& ds, int max_depth, bool include_missing_attrs,
    PyObject* absl_nonnull output_class,
    const PyKeyValueFactory* absl_nullable dict_factory,
    const PyKeyValueFactory* absl_nullable obj_factory) {
  // When `max_depth != -1`, we want objects/dicts/lists at `max_depth`
  // to be kept as DataItems and not converted to Python objects.
  // To do that, we extract a DataSlice, and keep track of the leaf DataItems.
  absl::flat_hash_set<ObjectId> objects_not_to_convert;

  // If max_depth is -1, we don't need to extract anything, just convert the
  // whole DataSlice.
  // If output_class is not none, max_depth is ignored and we are converting
  // everything until the output_class depth.
  // If the bag is null, we don't need to extract anything, since there are
  // no objects to convert, and the extraction operation below will fail.
  // Otherwise we use extract only to limit the depth.
  if (ds.GetBag() == nullptr || ds.GetSchemaImpl().is_itemid_schema() ||
      output_class != Py_None || max_depth == -1) {
    return ToPyImplInternal(ds, ds.GetBag(), include_missing_attrs,
                            objects_not_to_convert, output_class, dict_factory,
                            obj_factory);
  }
  auto leaf_callback = [&](const DataSliceImpl& slice, const DataItem& schema) {
    for (const DataItem& item : slice) {
      if (item.holds_value<ObjectId>()) {
        objects_not_to_convert.insert(item.value<ObjectId>());
      }
    }
    return absl::OkStatus();
  };
  ASSIGN_OR_RETURN(const DataSlice extracted_ds,
                   koladata::extract_utils_internal::ExtractWithSchema(
                       ds, ds.GetSchema(), max_depth,
                       /*casting_callback=*/std::nullopt, leaf_callback),
                   arolla::python::SetPyErrFromStatus(_));
  return ToPyImplInternal(extracted_ds, ds.GetBag(), include_missing_attrs,
                          objects_not_to_convert, output_class, dict_factory,
                          obj_factory);
}

}  // namespace

PyObject* absl_nullable PyDataSlice_to_py(PyObject* self,
                                          PyObject* const* py_args,
                                          Py_ssize_t nargs,
                                          PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor parser(FastcallArgParser(
      /*pos_only_n=*/0, /*parse_kwargs=*/false,
      {"max_depth", "include_missing_attrs", "output_class", "dict_factory",
       "obj_factory"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  const auto& ds = UnsafeDataSliceRef(self);

  PyObject* py_max_depth = args.kw_only_args["max_depth"];
  if (py_max_depth == nullptr) {
    PyErr_SetString(PyExc_TypeError,
                    "_to_py_impl() missing required keyword argument: "
                    "'max_depth'");
    return nullptr;
  }
  if (!PyLong_Check(py_max_depth)) {
    PyErr_Format(PyExc_TypeError, "expecting max_depth to be an int, got %s",
                 Py_TYPE(py_max_depth)->tp_name);
    return nullptr;
  }
  const int64_t max_depth = PyLong_AsLong(py_max_depth);
  if (PyErr_Occurred()) {
    return nullptr;
  }

  PyObject* py_include_missing_attrs =
      args.kw_only_args["include_missing_attrs"];
  if (py_include_missing_attrs == nullptr) {
    PyErr_SetString(PyExc_TypeError,
                    "_to_py_impl() missing required keyword argument: "
                    "'include_missing_attrs'");
    return nullptr;
  }
  if (!PyBool_Check(py_include_missing_attrs)) {
    PyErr_Format(PyExc_TypeError,
                 "expecting include_missing_attrs to be a bool, got %s",
                 Py_TYPE(py_include_missing_attrs)->tp_name);
    return nullptr;
  }
  const bool include_missing_attrs = py_include_missing_attrs == Py_True;

  PyObject* output_class = args.kw_only_args["output_class"];
  if (output_class == nullptr) {
    PyErr_SetString(PyExc_TypeError,
                    "_to_py_impl() missing required keyword argument: "
                    "'output_class'");
    return nullptr;
  }

  std::unique_ptr<PyKeyValueFactory> dict_factory;
  if (PyObject* arg = args.kw_only_args["dict_factory"]; arg != nullptr) {
    ASSIGN_OR_RETURN(dict_factory, PyKeyValueFactory::FromDictArg(arg),
                     arolla::python::SetPyErrFromStatus(_));
  }
  std::unique_ptr<PyKeyValueFactory> obj_factory;
  if (PyObject* arg = args.kw_only_args["obj_factory"]; arg != nullptr) {
    ASSIGN_OR_RETURN(obj_factory, PyKeyValueFactory::FromObjArg(arg),
                     arolla::python::SetPyErrFromStatus(_));
  }

  return ToPyImpl(ds, max_depth, include_missing_attrs, output_class,
                  dict_factory.get(), obj_factory.get());
}

}  // namespace koladata::python
