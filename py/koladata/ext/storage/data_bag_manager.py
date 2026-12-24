# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Management of a DataBag that is assembled from smaller bags.

The main user-facing abstraction in this module is the class DataBagManager.
"""

from __future__ import annotations

import collections
import concurrent.futures
import dataclasses
import os
from typing import AbstractSet, Collection, Iterable, cast
import uuid

from koladata import kd
from koladata.ext.storage import data_bag_manager_metadata_pb2 as metadata_pb2
from koladata.ext.storage import global_cache_lib

from google.protobuf import any_pb2


_INTERNAL_CALL = object()
_PARALLELISM = 256


@dataclasses.dataclass(frozen=True)
class BagToAdd:
  # For the semantics of the fields, please see the docstring of
  # DataBagManager.add_bags().
  bag_name: str
  bag: kd.types.DataBag
  dependencies: tuple[str, ...]
  custom_metadata: any_pb2.Any | None = None


class DataBagManager:
  """Manager of a DataBag that is assembled from multiple smaller bags.

  Short version of the contract:
  * Instances are not thread-safe.
  * Multiple instances can be created for the same persistence directory:
    * Multiple readers are allowed.
    * The effects of write operations (calls to add_bags() or keep_only_bags())
      are not propagated to other instances that already exist.
    * Concurrent writers are not allowed. A write operation will fail if the
      state of the persistence directory was modified in the meantime by another
      instance.

  It is often convenient to create a DataBag by incrementally adding smaller
  bags, where each of the smaller bags is an update to the large DataBag.

  This also provides the opportunity to persist the smaller bags separately,
  along with the stated dependencies among the smaller bags.

  Then at a later point, usually in a different process, one can reassemble the
  large DataBag. But instead of loading the entire DataBag, one can load only
  the smaller bags that are needed, thereby saving loading time and memory. In
  fact the smaller bags can be loaded incrementally, so that decisions about
  which bags to load can be made on the fly instead of up-front. In that way,
  the incremental creation of the large DataBag is mirrored by its incremental
  consumption.

  To streamline the consumption, you have to specify dependencies between the
  smaller bags when they are added. It is trivial to specify a linear chain of
  dependencies, but setting up a dependency DAG is easy and can significantly
  improve the loading time and memory usage of data consumers. In fact this
  class will always manage a rooted DAG of small bags, and a chain of bags is
  just a special case.

  This class manages the smaller bags, which are named, and their
  interdependencies. It also handles the persistence of the smaller bags along
  with some metadata to facilitate the later consumption of the data and also
  its further augmentation. The persistence uses a filesystem directory, which
  is hermetic in the sense that it can be moved or copied (although doing so
  will break branches if any exist - see the docstring of create_branch()). The
  persistence directory is consistent after each public operation of this class,
  provided that it is not modified externally and that there is sufficient space
  to accommodate the writes.

  This class is not thread-safe. When an instance is created for a persistence
  directory that is already populated, then the instance is initialized with
  the current state found in the persistence directory at that point in time.
  Write operations (calls to add_bags() or keep_only_bags()) by other instances
  for the same persistence directory are not propagated to this instance. A
  write operation will fail if the state of the persistence directory was
  modified in the meantime by another instance.
  """

  _persistence_dir: str
  _fs: kd.file_io.FileSystemInterface
  _metadata: metadata_pb2.DataBagManagerMetadata
  bag_cache: global_cache_lib.CacheType | None

  @classmethod
  def create_new(
      cls,
      persistence_dir: str,
      *,
      fs: kd.file_io.FileSystemInterface | None = None,
  ) -> DataBagManager:
    """Creates a new manager for the given persistence directory.

    Args:
      persistence_dir: The directory where the small bags and metadata will be
        persisted. It should either not exist, or it must be empty.
      fs: All interactions with the file system will go through this object. If
        None, then the default interaction with the file system is used.

    Returns:
      A new instance of DataBagManager, which writes its artifacts to the given
      persistence_dir via the given fs. The managed bag is initially empty.
    """
    fs = fs or kd.file_io.get_default_file_system_interaction()

    if not fs.exists(persistence_dir):
      fs.make_dirs(persistence_dir)
    if fs.glob(os.path.join(persistence_dir, '*')):  # if not empty dir:
      raise ValueError(
          'the persistence_dir must be empty or not exist yet. Got'
          f' {persistence_dir}'
      )

    metadata = metadata_pb2.DataBagManagerMetadata(
        version='1.0.0',
        metadata_update_number=0,
    )
    _persist_metadata(fs, persistence_dir, metadata)

    return cls(
        internal_call=_INTERNAL_CALL,
        persistence_dir=persistence_dir,
        fs=fs,
        metadata=metadata,
    )

  @classmethod
  def create_from_dir(
      cls,
      persistence_dir: str,
      *,
      fs: kd.file_io.FileSystemInterface | None = None,
  ) -> DataBagManager:
    """Initializes a manager from an existing persistence directory.

    Args:
      persistence_dir: The directory where the small bags and metadata are
        persisted. It must have been populated sometime in the past by an
        instance of DataBagManager.
      fs: All interactions with the file system will go through this object. If
        None, then the default interaction with the file system is used.

    Returns:
      A new instance of DataBagManager that is initialized from the given
      persistence directory.
    """
    fs = fs or kd.file_io.get_default_file_system_interaction()

    if not fs.exists(persistence_dir):
      raise ValueError(
          f'the persistence_dir does not exist. Got {persistence_dir}'
      )
    if not fs.glob(os.path.join(persistence_dir, '*')):  # if empty dir:
      raise ValueError(
          f'the persistence_dir must not be empty. Got {persistence_dir}'
      )

    return cls(
        internal_call=_INTERNAL_CALL,
        persistence_dir=persistence_dir,
        fs=fs,
        metadata=_read_latest_metadata(fs, persistence_dir),
    )

  def __init__(
      self,
      *,
      internal_call: object,
      persistence_dir: str,
      fs: kd.file_io.FileSystemInterface,
      metadata: metadata_pb2.DataBagManagerMetadata,
  ):
    """Initializes the manager.

    This constructor is private. To create an instance of this class, please use
    create_new() or create_from_dir().

    Args:
      internal_call: A sentinel object to ensure that this constructor is only
        called from within this module.
      persistence_dir: The directory where the small bags and metadata are
        persisted.
      fs: All interactions with the file system will go through this object.
      metadata: The metadata of the manager.
    """

    if internal_call is not _INTERNAL_CALL:
      raise ValueError(
          'please do not call the DataBagManager constructor directly; use the'
          ' class factory methods create_new() or create_from_dir() instead.'
      )

    self._persistence_dir = persistence_dir
    self._fs = fs
    self._metadata = metadata
    self.bag_cache = global_cache_lib.get_global_cache()

  def get_available_bag_names(self) -> AbstractSet[str]:
    """Returns the names of all bags that are managed by this manager.

    They include the initial empty bag (named ''), all bags that have been added
    to this manager instance, and all bags that were already persisted in the
    persistence directory before this manager instance was created.
    """
    return frozenset([m.name for m in self._metadata.data_bag_metadata])

  def get_custom_metadata(
      self, bag_names: Collection[str]
  ) -> dict[str, any_pb2.Any | None]:
    """Returns the custom metadata for the given bag names.

    Args:
      bag_names: The names of the bags whose custom metadata to retrieve. Must
        be a subset of get_available_bag_names().

    Returns:
      A dictionary mapping bag names to their custom metadata (or None if the
      bag does not have custom metadata).
    """
    bag_names_set = set(bag_names)
    result = {}
    for m in self._metadata.data_bag_metadata:
      if m.name in bag_names_set:
        result[m.name] = (
            m.custom_metadata if m.HasField('custom_metadata') else None
        )

    if len(result) != len(bag_names_set):
      unknown_bags = bag_names_set - result.keys()
      raise ValueError(
          'bag_names must be a subset of get_available_bag_names().'
          f' The following bags are not available: {sorted(unknown_bags)}'
      )
    return result

  def get_approx_size_to_be_loaded(
      self,
      bag_names: Collection[str],
      *,
      with_all_dependents: bool = False,
  ) -> int | None:
    """Returns the approximate total byte size of the bags to be loaded.

    This computes the sum of the approximate in-memory byte sizes (as returned
    by DataBag.get_approx_byte_size()) of all bags that will be loaded from disk
    (not counting those currently in the bag cache) if one calls load_bags()
    with the same arguments.

    Note that these are in-memory byte sizes representing the steady-state
    memory of the newly loaded bags after loading completes. There might be a
    higher memory peak during loading, and the serialized size on disk can
    differ because of compression.

    Args:
      bag_names: The names of the bags to be considered for simulated loading.
        It must be a subset of get_available_bag_names(). All their transitive
        dependencies will be considered as well.
      with_all_dependents: If True, then all the dependents of bag_names will
        also be considered. The dependents are computed transitively. All
        transitive dependencies of the dependents will also be considered.

    Returns:
      The sum of the approximate in-memory byte sizes of all bags that are
      currently not yet loaded from disk (or None if any of those bags does not
      have an approximate byte size recorded in its metadata, i.e. the bag was
      serialized before this field was introduced).
    """
    bags_to_load = self._get_dependency_closure(
        bag_names, with_all_dependents=with_all_dependents
    )
    cached_bags = self._get_cached_bags(bags_to_load)
    needed_bags = bags_to_load - cached_bags.keys()
    approx_byte_sizes = self._get_approx_byte_sizes(needed_bags)
    total_size = 0
    for size in approx_byte_sizes.values():
      if size is None:
        return None
      total_size += size
    return total_size

  def add_bags(self, bags_to_add: list[BagToAdd]):
    """Adds the given bags to the manager, which will persist them.

    Conceptually, the items of bags_to_add are added one by one in the order
    specified by the list. Each item of bags_to_add is a BagToAdd object with:
      - bag_name: The name of the bag to add. This must be a name that is not
        already present in get_available_bag_names() or any preceding item of
        bags_to_add.
      - bag: The DataBag to add.
      - dependencies: A collection of the names of the bags that `bag` depends
        on. It should include all the direct dependencies. There is no need to
        include transitive dependencies. All the names mentioned here must
        already be present in get_available_bag_names() or must be the name of
        some preceding item in bags_to_add.

    The implementation does not simply add the bags one by one - internally it
    persists them in parallel.

    Args:
      bags_to_add: A list of bags to add. They are added in the order given by
        the list.
    """
    available_bag_names = set(self.get_available_bag_names())
    for bag_to_add in bags_to_add:
      bag_name = bag_to_add.bag_name
      dependencies = bag_to_add.dependencies
      if bag_name in available_bag_names:
        raise ValueError(f"A bag with name '{bag_name}' was already added.")
      for d in dependencies:
        if d not in available_bag_names:
          raise ValueError(
              f"A dependency on a bag with name '{d}' is invalid, because such"
              ' a bag was not added before.'
          )
      available_bag_names.add(bag_name)

    self._add_bags(bags_to_add)

  def keep_only_bags(self, bag_names: Collection[str]) -> None:
    """Keeps only `bag_names` and their transitive dependencies in metadata.

    Writes a new metadata revision omitting all other bags without deleting any
    files, keeping storage append-only. Previously written bag files and earlier
    metadata files remain on disk, so already-open `DataBagManager` instances
    and branches created via `create_branch()` stay valid. Instances
    subsequently created via `create_from_dir()` will only see the retained
    bags, i.e. the union of `bag_names` and their transitive dependencies. Other
    bag names are freed up and may be used later in calls to `add_bags()`. If
    all currently available bags are already in the retained closure, this is a
    no-op.

    Concurrent writers are detected and rejected via `metadata_update_number`,
    matching `add_bags()`, leaving this instance unchanged on conflict.

    Args:
      bag_names: Names of the bags to retain (along with their transitive
        dependencies). Must be a subset of `get_available_bag_names()`. Empty
        input omits all bags from metadata.

    Raises:
      ValueError: If any name is not in `get_available_bag_names()`, or if a
        concurrent metadata update is detected before rename (a concurrent
        rename race may instead raise a filesystem error, matching
        `add_bags()`).
    """
    bags_to_keep = self._get_dependency_closure(
        bag_names, with_all_dependents=False
    )
    if len(bags_to_keep) == len(self._metadata.data_bag_metadata):
      return

    new_metadata = metadata_pb2.DataBagManagerMetadata(
        version=self._metadata.version,
        metadata_update_number=self._metadata.metadata_update_number + 1,
    )
    for m in self._metadata.data_bag_metadata:
      if m.name in bags_to_keep:
        new_metadata.data_bag_metadata.append(m)

    _persist_metadata(self._fs, self._persistence_dir, new_metadata)
    self._metadata = new_metadata

  def get_minimal_bag(
      self,
      bag_names: Collection[str],
      *,
      with_all_dependents: bool = False,
  ) -> kd.types.DataBag:
    """Returns a minimal bag that includes bag_names and all their dependencies.

    Args:
      bag_names: The name of the bags whose data must be included in the result.
        It must be a non-empty subset of get_available_bag_names(). These bags
        and their transitive dependencies will be included in the returned bag.
      with_all_dependents: If True, then the returned bag will also include all
        the dependents of bag_names. The dependents are computed transitively.
        All transitive dependencies of the dependents are then also included in
        the result.

    Returns:
      A minimal bag that has the data of the requested small bags. It will not
      include any bags that are not in the closure mentioned above.
    """
    bag_name_to_bag_dict = self.load_bags(
        bag_names, with_all_dependents=with_all_dependents
    )
    return self._make_single_bag(bag_name_to_bag_dict)

  def extract_bags(
      self,
      bag_names: Collection[str],
      *,
      with_all_dependents: bool = False,
      output_dir: str,
      fs: kd.file_io.FileSystemInterface | None = None,
  ):
    """Extracts the requested bags to the given output directory.

    To extract all the bags managed by this manager, you can call this function
    with the arguments bag_names=get_available_bag_names().

    Args:
      bag_names: The names of the bags that will be extracted. They must be a
        subset of get_available_bag_names(). The extraction will also include
        their transitive dependencies.
      with_all_dependents: If True, then the extracted bags will also include
        all dependents of bag_names. The dependents are computed transitively.
        All transitive dependencies of the dependents will also be included in
        the extraction.
      output_dir: The directory to which the bags will be extracted. It must
        either be empty or not exist yet.
      fs: All interactions with the file system for output_dir will happen via
        this instance.
    """
    bag_name_to_bag = self.load_bags(
        bag_names, with_all_dependents=with_all_dependents
    )
    bag_dependencies = self._get_dependency_relation()

    fs = fs or kd.file_io.get_default_file_system_interaction()
    if not fs.exists(output_dir):
      fs.make_dirs(output_dir)
    if fs.glob(os.path.join(output_dir, '*')):
      raise ValueError(
          f'The output_dir must be empty or not exist yet. Got {output_dir}'
      )
    # Using a new manager is convenient, yet it might become problematic because
    # it will load all the bags into memory and keep them in memory. An
    # alternative would be to populate the output_dir directly, i.e. without
    # using a new manager. Or to provide a way to unload the bags from the
    # memory of the new manager.
    new_manager = DataBagManager.create_new(output_dir, fs=fs)
    bags_to_add = [
        BagToAdd(
            bag_name,
            bag=bag_name_to_bag[bag_name],
            dependencies=tuple(bag_dependencies[bag_name]),
        )
        for bag_name in self.canonical_topological_sorting(
            bag_name_to_bag.keys()
        )
    ]
    new_manager.add_bags(bags_to_add)

  def create_branch(
      self,
      bag_names: Collection[str],
      *,
      with_all_dependents: bool = False,
      output_dir: str,
      fs: kd.file_io.FileSystemInterface | None = None,
  ):
    """Creates a branch of the current manager in a new persistence directory.

    This function is very similar to extract_bags(), but it does not copy any of
    the bags. Instead, it will simply point to the original files. A manager
    for output_dir will therefore depend on the persistence directory of the
    current manager, which should not be moved or deleted as long as output_dir
    is used. After this function returns, the current manager and its branch
    are independent: adding bags to the current manager will not affect the
    branch, and similarly the branch won't affect the current manager.

    To create a branch with all the bags managed by this manager, you can call
    this function with the arguments bag_names=get_available_bag_names().

    Args:
      bag_names: The names of the bags that must be included in the branch. They
        must be a subset of get_available_bag_names(). The branch will also
        include their transitive dependencies.
      with_all_dependents: If True, then the branch will also include all the
        dependents of bag_names. The dependents are computed transitively. All
        the transitive dependencies of the dependents will also be included in
        the branch.
      output_dir: The directory in which the branch will be created. It must
        either be empty or not exist yet.
      fs: All interactions with the file system for output_dir will happen via
        this instance.
    """
    bags_to_branch = self._get_dependency_closure(
        bag_names, with_all_dependents=with_all_dependents
    )
    fs = fs or kd.file_io.get_default_file_system_interaction()
    if not fs.exists(output_dir):
      fs.make_dirs(output_dir)
    if fs.glob(os.path.join(output_dir, '*')):
      raise ValueError(
          f'The output_dir must be empty or not exist yet. Got {output_dir}'
      )

    branch_metadata = metadata_pb2.DataBagManagerMetadata()
    branch_metadata.version = self._metadata.version
    branch_metadata.metadata_update_number = 0
    # The branch will be consistent with the total order of the bags in the
    # current manager, i.e. the order in which the bags were added.
    for bag_metadata in self._metadata.data_bag_metadata:
      if bag_metadata.name not in bags_to_branch:
        continue
      branch_bag_metadata = metadata_pb2.DataBagMetadata()
      branch_bag_metadata.CopyFrom(bag_metadata)
      if not branch_bag_metadata.HasField('directory'):
        branch_bag_metadata.directory = self._persistence_dir
      branch_metadata.data_bag_metadata.append(branch_bag_metadata)

    _persist_metadata(fs, output_dir, branch_metadata)

  def load_bags(
      self,
      bag_names: Collection[str],
      *,
      with_all_dependents: bool = False,
  ) -> dict[str, kd.types.DataBag]:
    """Loads the requested bags and their transitive dependencies.

    Args:
      bag_names: The names of the bags that should be loaded. It must be a
        subset of get_available_bag_names(). All their transitive dependencies
        will be loaded as well.
      with_all_dependents: If True, then all the dependents of bag_names will
        also be loaded. The dependents are computed transitively. All transitive
        dependencies of the dependents will also be loaded.

    Returns:
      A dictionary mapping the names of the loaded bags to their data. The names
      are guaranteed to be the same as
      self._get_dependency_closure(
          bag_names, with_all_dependents=with_all_dependents
      )
    """
    bags_to_load = self._get_dependency_closure(
        bag_names, with_all_dependents=with_all_dependents
    )
    return self._load_exactly_these_bags(bags_to_load)

  def _add_bags(self, bags_to_add: list[BagToAdd]):
    """Adds the given bags in the given order to this manager.

    Callers must make sure that all the bags have fresh names and that all the
    dependencies are valid.

    Args:
      bags_to_add: A list of bags to add. They are added in the order given by
        the list.
    """
    # Write the bags to files and compute their approximate byte sizes in
    # parallel.
    bags = [bag_to_add.bag for bag_to_add in bags_to_add]
    bag_filenames = self._get_fresh_bag_filenames(len(bags_to_add))
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=_PARALLELISM
    ) as executor:
      write_futures = [
          executor.submit(self._write_bag_to_file, bag, bag_filename)
          for bag, bag_filename in zip(bags, bag_filenames)
      ]
      size_futures = [executor.submit(bag.get_approx_byte_size) for bag in bags]
    # Make sure all the writes and size computations completed successfully.
    for future in write_futures:
      future.result()
    approx_byte_sizes = [future.result() for future in size_futures]

    new_metadata = metadata_pb2.DataBagManagerMetadata()
    new_metadata.CopyFrom(self._metadata)
    new_metadata.metadata_update_number += 1
    for bag_to_add, bag_filename, approx_byte_size in zip(
        bags_to_add, bag_filenames, approx_byte_sizes
    ):
      db_meta = metadata_pb2.DataBagMetadata(
          name=bag_to_add.bag_name,
          filename=bag_filename,
          dependencies=bag_to_add.dependencies,
          approx_byte_size=approx_byte_size,
      )
      if bag_to_add.custom_metadata is not None:
        db_meta.custom_metadata.CopyFrom(bag_to_add.custom_metadata)
      new_metadata.data_bag_metadata.append(db_meta)

    # Persist the new metadata in a transactional way. Concurrent writers are
    # detected and prevented from overwriting each other's changes when self._fs
    # supports atomic file-to-file renames.
    _persist_metadata(self._fs, self._persistence_dir, new_metadata)
    # The new metadata has be committed to disk. The persistence directory is
    # now at a new revision, but `self` is still at the revision where it was
    # when update() was called. Next, we want to update the state of "self" in a
    # transactional way to the new revision.
    try:
      # This assignment is atomic. The only purpose of this try block is to
      # show where to put assignments to future attributes that are conceptually
      # part of the transaction. Note that populating the cache is not part of
      # the transaction; it is done below after this try-except block.
      self._metadata = new_metadata
    except BaseException as e:
      e.add_note(
          'The manager is in an inconsistent state. Please use a new manager'
          ' instance to avoid data corruption.'
      )
      raise

    if self.bag_cache is None:
      return
    # Populate the cache with the newly added bags.
    # If the cache is partially updated, e.g. when a KeyboardInterrupt happens
    # during the loop below, then the state of the current manager remains
    # consistent. It only means that the bags will have to be loaded from disk
    # the next time they are needed.
    for bag_to_add, bag_filename, approx_byte_size in zip(
        bags_to_add, bag_filenames, approx_byte_sizes
    ):
      cache_key = _get_bag_cache_key(
          bag_name=bag_to_add.bag_name,
          bag_filepath=self._get_bag_filepath_from_filename(bag_filename),
      )
      cache_value = bag_to_add.bag
      entry_metadata = _make_cache_entry_metadata(
          cache_key=cache_key,
          cache_value_approx_byte_size=approx_byte_size,
      )
      # The cache.set() method asks callers to use its return value and not to
      # use the value passed in argument `value` in subsequent code - this is to
      # minimize the memory footprint when another thread has set a value for
      # `cache_key` in the meantime.
      # Here we do not communicate the return value of cache.set() back to the
      # caller, because we know it will be identical to `bag_to_add.bag`. The
      # reason is that no other thread could have set a value for cache_key,
      # which depends on the bag_filepath and hence bag_filename - a fresh
      # filename generated privately here and that embodies a fresh UUID.
      self.bag_cache.set(
          key=cache_key, value=cache_value, metadata=entry_metadata
      )

  def _make_single_bag(
      self, bag_name_to_bag: dict[str, kd.types.DataBag]
  ) -> kd.types.DataBag:
    """Returns a single bag from the given bag dictionary.

    Args:
      bag_name_to_bag: The named bags whose data will be put in the result. The
        result will contain exactly the data of the given bags, so all the
        needed dependencies must already be included in bag_name_to_bag.

    Returns:
      A single bag composed of the bags in bag_name_to_bag. The bags are
      combined in the order given by the canonical topological sorting of the
      bag names.
    """
    bags = [
        bag_name_to_bag[bn]
        for bn in self.canonical_topological_sorting(bag_name_to_bag.keys())
    ]
    return kd.bags.updated(*bags)

  def _get_dependency_closure(
      self, bag_names: Collection[str], *, with_all_dependents: bool
  ) -> AbstractSet[str]:
    """Returns the specified bags and all their transitive dependencies.

    Args:
      bag_names: The names of the bags that should be included in the closure.
        It must be a subset of get_available_bag_names(). All their transitive
        dependencies will also be included in the closure.
      with_all_dependents: If True, then all the dependents of bag_names will
        also be included in the closure. The dependents are computed
        transitively. All transitive dependencies of the dependents will also be
        included in the closure.

    Returns:
      The names of the bags in the minimal closure specified by the arguments.
    """
    # bag_names must be a collection of strings, not a single string that is
    # interpreted as a collection of character strings:
    assert not isinstance(bag_names, (str, bytes))
    bags_to_consider = set(bag_names)
    unknown_bags = bags_to_consider - self.get_available_bag_names()
    if unknown_bags:
      raise ValueError(
          'bag_names must be a subset of get_available_bag_names(). The'
          f' following bags are not available: {sorted(unknown_bags)}'
      )

    if with_all_dependents:
      bags_to_consider.update(
          self._get_reflexive_and_transitive_closure_image(
              self._get_reverse_dependency_relation(), bags_to_consider  # pyrefly: ignore[bad-argument-type]
          )
      )
    return self._get_reflexive_and_transitive_closure_image(
        self._get_dependency_relation(), bags_to_consider  # pyrefly: ignore[bad-argument-type]
    )

  def _get_dependency_relation(self) -> dict[str, Collection[str]]:
    """Returns a dictionary with the full dependency graph."""
    return {m.name: m.dependencies for m in self._metadata.data_bag_metadata}

  def _get_reverse_dependency_relation(self) -> dict[str, AbstractSet[str]]:
    """Returns a dictionary with the full reverse dependency graph."""
    result = collections.defaultdict(set)
    for bag_name, dependencies in self._get_dependency_relation().items():
      for dependency in dependencies:
        result[dependency].add(bag_name)
    return result  # pyrefly: ignore[bad-return]

  def _get_reflexive_and_transitive_closure_image(
      self,
      relation: dict[str, Iterable[str]],
      bag_names: AbstractSet[str],
  ) -> AbstractSet[str]:
    """Computes the closure of `relation` and returns the image of `bag_names`."""
    unvisited = set(bag_names)
    result = set()
    while unvisited:
      current = unvisited.pop()
      if current in result:
        continue
      result.add(current)
      unvisited.update(relation[current])
    return result

  def _get_approx_byte_sizes(
      self, bag_names: Collection[str]
  ) -> dict[str, int | None]:
    """Returns the approximate in-memory byte sizes for the given bag names."""
    bag_names_set = set(bag_names)
    result = {}
    for m in self._metadata.data_bag_metadata:
      if m.name in bag_names_set:
        result[m.name] = (
            m.approx_byte_size if m.HasField('approx_byte_size') else None
        )
    return result

  def _get_cached_bags(
      self, bag_names: AbstractSet[str]
  ) -> dict[str, kd.types.DataBag]:
    """Returns the bags from `bag_names` that are found in the bag cache."""
    if self.bag_cache is None:
      return {}
    result = {
        bn: self.bag_cache.get(
            _get_bag_cache_key(
                bag_name=bn, bag_filepath=self._get_bag_filepath(bn)
            )
        )
        for bn in bag_names
    }
    return {
        k: v
        for k, v in result.items()
        if v is not None and isinstance(v, kd.types.DataBag)
    }

  def _load_exactly_these_bags(
      self, bags_to_load: AbstractSet[str]
  ) -> dict[str, kd.types.DataBag]:
    """Loads exactly the requested bags.

    Loading from disk is done only when the requested bag is not found in the
    bag cache.

    Args:
      bags_to_load: The names of the bags to load. They must be a subset of
        get_available_bag_names().

    Returns:
      A dictionary mapping the requested bag names to the corresponding
      DataBags.
    """
    result = self._get_cached_bags(bags_to_load)
    needed_bags = bags_to_load - result.keys()
    bag_approx_byte_sizes = self._get_approx_byte_sizes(bags_to_load)
    bags_missing_size = {
        bag_name
        for bag_name, size in bag_approx_byte_sizes.items()
        if size is None
    }
    bags_needing_work = needed_bags | bags_missing_size
    if not bags_needing_work:
      return result

    def get_bag_and_size(bag_name: str) -> tuple[kd.types.DataBag, int]:
      bag = (
          self._read_bag_from_file(bag_name)
          if bag_name in needed_bags
          else result[bag_name]
      )
      size = bag_approx_byte_sizes[bag_name]
      if size is None:
        size = bag.get_approx_byte_size()
      return bag, size

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=_PARALLELISM
    ) as executor:
      futures = {
          bag_name: executor.submit(get_bag_and_size, bag_name)
          for bag_name in bags_needing_work
      }
    bags_and_sizes = {
        bag_name: future.result() for bag_name, future in futures.items()
    }
    if bags_missing_size:
      for m in self._metadata.data_bag_metadata:
        if m.name in bags_missing_size:
          m.approx_byte_size = bags_and_sizes[m.name][1]

    for bag_name in needed_bags:
      bag, approx_byte_size = bags_and_sizes[bag_name]
      if self.bag_cache is None:
        result[bag_name] = bag
        continue
      cache_key = _get_bag_cache_key(
          bag_name=bag_name,
          bag_filepath=self._get_bag_filepath(bag_name),
      )
      cache_value = bag
      entry_metadata = _make_cache_entry_metadata(
          cache_key=cache_key,
          cache_value_approx_byte_size=approx_byte_size,
      )
      result[bag_name] = cast(
          kd.types.DataBag,
          self.bag_cache.set(
              key=cache_key, value=cache_value, metadata=entry_metadata
          ),
      )
    return result

  def canonical_topological_sorting(
      self,
      bag_names: AbstractSet[str],
  ) -> list[str]:
    """Returns the canonical sorting of the bags in bag_names wrt dependencies.

    The canonical sorting agrees with the order in which the bags were added.
    Since all the dependencies must already be available when a new bag is
    added, the total order in which the bags were added serves as the canonical
    topological sorting of the bags wrt the dependency relation.

    The result of this function will only contain the elements of bag_names, so
    callers must make sure that bag_names includes all the bags, dependent bags
    and bag dependencies that they are interested in.

    Using a canonical sorting helps to make the code more deterministic. Users
    might forget to specify a dependency between two bags that have a
    conflicting value for an attribute. With the canonical ordering, such bags
    will always be merged in a fixed order when they are both needed, so the
    behavior will be more predictable and easier to debug.

    Args:
      bag_names: The names of the bags to sort. They must be a subset of
        get_available_bag_names().

    Returns:
      A topological sorting of the bags in bag_names wrt dependencies.
    """
    bag_name_to_add_index = {
        m.name: i for i, m in enumerate(self._metadata.data_bag_metadata)
    }
    return sorted(bag_names, key=lambda name: bag_name_to_add_index[name])

  def _get_fresh_bag_filenames(self, num_filenames: int) -> list[str]:
    """Returns `num_filenames` filenames for bags that have not been used before."""
    session_id = _get_uuid()
    return [f'bag-{session_id}-{i:012d}.kd' for i in range(num_filenames)]

  def _write_bag_to_file(self, bag: kd.types.DataBag, bag_filename: str):
    """Serializes the given bag and writes it to file."""
    kd.s11n.dump(
        bag, self._get_bag_filepath_from_filename(bag_filename), fs=self._fs
    )

  def _get_bag_filepath(self, bag_name: str) -> str:
    bag_metadata = next(
        m for m in self._metadata.data_bag_metadata if m.name == bag_name
    )
    if bag_metadata.HasField('directory'):
      return os.path.join(bag_metadata.directory, bag_metadata.filename)
    else:
      return self._get_bag_filepath_from_filename(bag_metadata.filename)

  def _read_bag_from_file(self, bag_name: str) -> kd.types.DataBag:
    """Returns a bag read from file."""
    bag_filepath = self._get_bag_filepath(bag_name)
    with self._fs.open(bag_filepath, 'rb') as f:
      bag = kd.s11n.safer_loads(cast(bytes, f.read()))
    if not isinstance(bag, kd.types.DataBag):
      raise ValueError(
          f'expected a DataBag in {bag_filepath!r}, got {type(bag).__name__}'
      )
    return bag

  def _get_bag_filepath_from_filename(self, bag_filename: str) -> str:
    return os.path.join(self._persistence_dir, bag_filename)


def _get_uuid() -> str:
  return str(uuid.uuid1())


# The update number is padded to 12 digits in filenames.
_UPDATE_NUMBER_NUM_DIGITS = 12


def _persist_metadata(
    fs: kd.file_io.FileSystemInterface,
    persistence_dir: str,
    metadata: metadata_pb2.DataBagManagerMetadata,
):
  """Persists the given metadata to disk.

  The writing of the metadata is atomic if `fs.rename(src_file, dst_file,
  overwrite=False)` is atomic, i.e. if the given `fs` object to interact with
  the file system supports atomic file-to-file renaming. In that case,
  concurrent writers are detected and prevented from overwriting each other's
  changes.

  Args:
    fs: The filesystem interface to use.
    persistence_dir: The persistence directory of the manager.
    metadata: The metadata to persist.
  """
  update_number = str(metadata.metadata_update_number).zfill(
      _UPDATE_NUMBER_NUM_DIGITS
  )
  final_filepath = os.path.join(persistence_dir, f'metadata-{update_number}.pb')
  if fs.exists(final_filepath):
    # Fail fast if the metadata already exists. No point in writing a temporary
    # file that will end up not being used because of this error.
    raise ValueError(
        f'While attemping to commit update {metadata.metadata_update_number},'
        ' we detected that it is already present in the destination directory'
        f' {persistence_dir}. Some other process must have updated the'
        ' directory in parallel. Updates via this manager are not possible'
        ' anymore. Consider calling create_branch() with a new directory to'
        ' create a new manager instance with the same state as this one but'
        ' that can perform updates, or create a new manager instance for'
        f' {persistence_dir} and attempt the update again.'
    )
  temp_filepath = os.path.join(
      persistence_dir,
      f'metadata-{update_number}-{_get_uuid()}.pb',
  )
  with fs.open(temp_filepath, 'wb') as f:
    f.write(metadata.SerializeToString())
  fs.rename(temp_filepath, final_filepath, overwrite=False)


def _read_latest_metadata(
    fs: kd.file_io.FileSystemInterface,
    persistence_dir: str,
) -> metadata_pb2.DataBagManagerMetadata:
  update_number_pattern = '[0-9]' * _UPDATE_NUMBER_NUM_DIGITS
  committed_metadata_filepaths = fs.glob(
      os.path.join(persistence_dir, f'metadata-{update_number_pattern}.pb')
  )
  latest_metadata_filepath = max(committed_metadata_filepaths)
  with fs.open(latest_metadata_filepath, 'rb') as f:
    return metadata_pb2.DataBagManagerMetadata.FromString(f.read())  # pyrefly: ignore[bad-argument-type]


def _get_bag_cache_key(*, bag_name: str, bag_filepath: str) -> str:
  # We include the bag name in the cache key because users might move
  # manager directories around in the filesystem, and nothing prevents them from
  # swapping the filesystem locations of two unrelated managers. Since the only
  # client of DataBagManager is DataSliceManager, which uses UUIDs for bag
  # names, the scheme used here to generate cache keys is robust with respect to
  # such moves/swaps/overwrites.
  return f'bag_name:{bag_name} filepath:{bag_filepath}'


def _make_cache_entry_metadata(
    *,
    cache_key: str,
    cache_value_approx_byte_size: int,
) -> global_cache_lib.CacheEntryMetadata:
  return global_cache_lib.CacheEntryMetadata(
      num_bytes_estimate=len(cache_key) + cache_value_approx_byte_size,
  )
