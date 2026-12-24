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

import concurrent.futures
import itertools
import os
import re
import shutil
import threading
from unittest import mock
from absl.testing import absltest
from absl.testing import parameterized
from arolla import arolla
from koladata import kd
from koladata.ext.storage import data_bag_manager as dbm
from koladata.ext.storage import data_bag_manager_metadata_pb2 as metadata_pb2
from koladata.ext.storage import global_cache_lib
from google.protobuf import any_pb2


BagToAdd = dbm.BagToAdd
DataBagManager = dbm.DataBagManager


class DataBagManagerTest(parameterized.TestCase):

  def assert_equivalent_bags(self, bag0, bag1):
    kd.testing.assert_equivalent(bag0, bag1)

  def test_typical_usage(self):
    persistence_dir = os.path.join(self.create_tempdir().full_path, 'bags')
    o = kd.new(a=1, b=2, c=3)

    manager = DataBagManager.create_new(persistence_dir)
    self.assertEqual(manager.get_available_bag_names(), set())
    self.assert_equivalent_bags(manager.get_minimal_bag(set()), kd.bag())
    self.assertEqual(manager._metadata.version, '1.0.0')

    bag0 = o.get_bag()
    manager.add_bags([BagToAdd('bag0', bag0, dependencies=())])
    self.assertEqual(manager.get_available_bag_names(), {'bag0'})
    self.assert_equivalent_bags(manager.get_minimal_bag({'bag0'}), bag0)
    self.assertEqual(manager._metadata.version, '1.0.0')

    bag1 = kd.attrs(o, c=4, d=5, e=6)
    manager.add_bags([BagToAdd('bag1', bag1, dependencies=('bag0',))])
    self.assertEqual(manager.get_available_bag_names(), {'bag0', 'bag1'})
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag0', 'bag1'}),
        kd.bags.updated(bag0, bag1),
    )

    bag2 = kd.attrs(o, e=7, f=8)
    manager.add_bags([BagToAdd('bag2', bag2, dependencies=('bag1',))])
    self.assertEqual(
        manager.get_available_bag_names(), {'bag0', 'bag1', 'bag2'}
    )
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag0', 'bag1', 'bag2'}),
        kd.bags.updated(bag0, bag1, bag2),
    )

    bag3 = kd.attrs(o, d=9, g=10, h=11)
    manager.add_bags([BagToAdd('bag3', bag3, dependencies=('bag1',))])
    self.assertEqual(
        manager.get_available_bag_names(), {'bag0', 'bag1', 'bag2', 'bag3'}
    )
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag0', 'bag1', 'bag2', 'bag3'}),
        kd.bags.updated(bag0, bag1, bag2, bag3),
    )

    bag4 = kd.attrs(o, i=12, j=13)
    manager.add_bags([BagToAdd('bag4', bag4, dependencies=('bag0',))])
    self.assertEqual(
        manager.get_available_bag_names(),
        {'bag0', 'bag1', 'bag2', 'bag3', 'bag4'},
    )
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag0', 'bag1', 'bag2', 'bag3', 'bag4'}),
        kd.bags.updated(bag0, bag1, bag2, bag3, bag4),
    )

    # Each of the following subtests will initialize a new manager from the same
    # persistence_dir that was populated above.

    with self.subTest('InitializeFromPersistenceDir'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assertEqual(
          manager.get_available_bag_names(),
          {'bag0', 'bag1', 'bag2', 'bag3', 'bag4'},
      )
      self.assert_equivalent_bags(manager.get_minimal_bag(set()), kd.bag())
      self.assertEqual(manager._metadata.version, '1.0.0')

    with self.subTest('LoadAllBags'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag(manager.get_available_bag_names()),
          kd.bags.updated(bag0, bag1, bag2, bag3, bag4),
      )

    with self.subTest('LoadsAllTransitiveDependencies'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag3'}),
          kd.bags.updated(bag0, bag1, bag3),
      )

    with self.subTest('LoadsAllTransitiveDependents'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag1'}, with_all_dependents=True),
          kd.bags.updated(bag0, bag1, bag2, bag3),  # bag4 is not loaded
      )

    with self.subTest('LoadEmptySetOfBagNames'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(manager.get_minimal_bag({}), kd.bag())
      self.assert_equivalent_bags(
          manager.get_minimal_bag({}, with_all_dependents=True),
          kd.bag(),
      )

    # Next, we test that the persistence_dir is hermetic by moving it to a
    # new location and then initializing a new manager from the new location.

    new_persistence_dir = os.path.join(self.create_tempdir().full_path, 'copy')
    shutil.move(persistence_dir, new_persistence_dir)
    persistence_dir = new_persistence_dir

    manager = DataBagManager.create_from_dir(persistence_dir)
    self.assertEqual(
        manager.get_available_bag_names(),
        {'bag0', 'bag1', 'bag2', 'bag3', 'bag4'},
    )
    self.assert_equivalent_bags(manager.get_minimal_bag({'bag0'}), bag0)
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag3'}), kd.bags.updated(bag0, bag1, bag3)
    )
    self.assertEqual(manager._metadata.version, '1.0.0')

    # We can add further bags to a manager that was initialized from a
    # persistence_dir that was already populated.

    manager = DataBagManager.create_from_dir(persistence_dir)
    bag5 = kd.attrs(o, h=14, k=15, l=16)
    manager.add_bags([BagToAdd('bag5', bag5, dependencies=('bag3',))])
    self.assertEqual(
        manager.get_available_bag_names(),
        {'bag0', 'bag1', 'bag2', 'bag3', 'bag4', 'bag5'},
    )
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag0', 'bag1', 'bag3', 'bag5'}),
        kd.bags.updated(bag0, bag1, bag3, bag5),
    )

    # These additional bags are also persisted, and can be picked up by new
    # manager instances.

    manager = DataBagManager.create_from_dir(persistence_dir)
    self.assertEqual(
        manager.get_available_bag_names(),
        {'bag0', 'bag1', 'bag2', 'bag3', 'bag4', 'bag5'},
    )
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag5'}),
        kd.bags.updated(bag0, bag1, bag3, bag5),
    )
    self.assertEqual(manager._metadata.version, '1.0.0')

    # The dependencies of dependents are also loaded.
    # Add a new bag6, which depends on bag5 and bag4. As a result, bag5 will get
    # a new dependent, namely bag6, which in turn depends on bag4, which isn't
    # in the transitive dependencies of bag5, but which must be loaded when we
    # ask to load bag5 and all its dependents.
    manager = DataBagManager.create_from_dir(persistence_dir)
    bag6 = kd.attrs(o, j=17, l=18, m=19)
    manager.add_bags(
        [
            BagToAdd(
                'bag6',
                bag6,
                dependencies=(
                    'bag4',
                    'bag5',
                ),
            )
        ]
    )
    # Start using a new manager initialized from the persistence dir.
    manager = DataBagManager.create_from_dir(persistence_dir)
    self.assert_equivalent_bags(
        manager.get_minimal_bag({'bag5'}, with_all_dependents=True),
        kd.bags.updated(bag0, bag1, bag3, bag4, bag5, bag6),
    )

    # We can get a minimal bag that includes only the requested bags and their
    # transitive dependencies, without any extra bags that happen to be loaded.

    with self.subTest('GetMinimalBag'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag5'}),
          kd.bags.updated(bag0, bag1, bag3, bag5),
      )

      # Loading more bags should not affect the minimal bag:
      manager.get_minimal_bag(set(), with_all_dependents=True)  # Load all bags.
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag5'}),
          kd.bags.updated(bag0, bag1, bag3, bag5),  # Still the same.
      )

    with self.subTest('GetMinimalBagWithAllDependents'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag5'}, with_all_dependents=True),
          kd.bags.updated(bag0, bag1, bag3, bag4, bag5, bag6),
      )
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag5'}, with_all_dependents=False),
          kd.bags.updated(bag0, bag1, bag3, bag5),
      )

    # We can also extract the bags from the manager, as the following subtests
    # show.

    with self.subTest('ExtractBags'):
      new_persistence_dir = self.create_tempdir().full_path
      manager.extract_bags(
          bag_names={'bag5'},
          output_dir=new_persistence_dir,
      )
      extracted_manager = DataBagManager.create_from_dir(new_persistence_dir)
      self.assertEqual(
          extracted_manager.get_available_bag_names(),
          {'bag0', 'bag1', 'bag3', 'bag5'},
      )
      self.assert_equivalent_bags(
          extracted_manager.get_minimal_bag({'bag3'}),
          kd.bags.updated(bag0, bag1, bag3),
      )

    with self.subTest('ExtractBagsWithAllDependents'):
      new_persistence_dir = self.create_tempdir().full_path
      manager.extract_bags(
          bag_names={'bag5'},
          with_all_dependents=True,
          output_dir=new_persistence_dir,
      )
      extracted_manager = DataBagManager.create_from_dir(new_persistence_dir)
      self.assertEqual(
          extracted_manager.get_available_bag_names(),
          {'bag0', 'bag1', 'bag3', 'bag4', 'bag5', 'bag6'},
      )
      self.assert_equivalent_bags(
          extracted_manager.get_minimal_bag({'bag5'}),
          kd.bags.updated(bag0, bag1, bag3, bag5),
      )

  def test_non_existing_persistence_dir_with_initial_bag(self):
    persistence_dir = os.path.join(self.create_tempdir().full_path, 'fresh_dir')
    manager = DataBagManager.create_new(persistence_dir)
    self.assertEqual(manager.get_available_bag_names(), set())
    self.assert_equivalent_bags(manager.get_minimal_bag(set()), kd.bag())
    self.assertEqual(manager._metadata.version, '1.0.0')

  def test_empty_persistence_dir_initialization(self):
    persistence_dir = self.create_tempdir().full_path  # Exists and empty.
    manager = DataBagManager.create_new(persistence_dir)
    self.assertEqual(manager.get_available_bag_names(), set())
    self.assert_equivalent_bags(manager.get_minimal_bag(set()), kd.bag())
    self.assertEqual(manager._metadata.version, '1.0.0')

  def test_canonical_topological_sorting(self):
    bag_names = ['bag0', 'bag1', 'bag2']
    for name0, name1, name2 in itertools.permutations(bag_names):
      persistence_dir = self.create_tempdir().full_path
      manager = DataBagManager.create_new(persistence_dir)
      manager.add_bags([BagToAdd(name0, kd.bag(), dependencies=())])
      manager.add_bags([BagToAdd(name1, kd.bag(), dependencies=())])
      manager.add_bags([BagToAdd(name2, kd.bag(), dependencies=())])
      # The above 3 bags have no inter-dependencies, so any permutation of them
      # is a valid topological sorting wrt the dependency relation. However, the
      # *canonical* topological sorting reflects the order in which the bags
      # were added. It is always deterministic and fixed:
      expected_canonical_sorting = [name0, name1, name2]
      self.assertEqual(
          manager.canonical_topological_sorting(set(bag_names)),
          expected_canonical_sorting,
      )

    # The same holds when the bags are added in one go:
    for name0, name1, name2 in itertools.permutations(bag_names):
      persistence_dir = self.create_tempdir().full_path
      manager = DataBagManager.create_new(persistence_dir)
      manager.add_bags([
          dbm.BagToAdd(name0, kd.bag(), dependencies=()),
          dbm.BagToAdd(name1, kd.bag(), dependencies=()),
          dbm.BagToAdd(name2, kd.bag(), dependencies=()),
      ])
      expected_canonical_sorting = [name0, name1, name2]
      self.assertEqual(
          manager.canonical_topological_sorting(set(bag_names)),
          expected_canonical_sorting,
      )

  def test_custom_metadata(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    # Create custom metadata using a proto that is already in deps
    metadata_val = metadata_pb2.DataBagMetadata(name='my-custom-metadata-test')
    custom_metadata = any_pb2.Any()
    custom_metadata.Pack(metadata_val)

    # Add bag with custom metadata
    bag0 = kd.bag()
    manager.add_bags([
        BagToAdd('bag0', bag0, dependencies=(), custom_metadata=custom_metadata)
    ])

    # Add bag without custom metadata
    bag1 = kd.bag()
    manager.add_bags([BagToAdd('bag1', bag1, dependencies=('bag0',))])

    # Verify get_custom_metadata
    metadata_dict = manager.get_custom_metadata(['bag0', 'bag1'])
    self.assertLen(metadata_dict, 2)

    # Check bag0 metadata
    bag0_meta = metadata_dict['bag0']
    self.assertIsNotNone(bag0_meta)
    assert bag0_meta is not None
    unpacked_val = metadata_pb2.DataBagMetadata()
    bag0_meta.Unpack(unpacked_val)
    self.assertEqual(unpacked_val.name, 'my-custom-metadata-test')

    # Check bag1 metadata (should be None)
    self.assertIsNone(metadata_dict['bag1'])

    # Verify persistence
    manager2 = DataBagManager.create_from_dir(persistence_dir)
    metadata_dict2 = manager2.get_custom_metadata(['bag0', 'bag1'])
    self.assertLen(metadata_dict2, 2)

    bag0_meta2 = metadata_dict2['bag0']
    self.assertIsNotNone(bag0_meta2)
    assert bag0_meta2 is not None
    unpacked_val2 = metadata_pb2.DataBagMetadata()
    bag0_meta2.Unpack(unpacked_val2)
    self.assertEqual(unpacked_val2.name, 'my-custom-metadata-test')
    self.assertIsNone(metadata_dict2['bag1'])

    # Verify error for unknown bag
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'bag_names must be a subset of get_available_bag_names().'
            " The following bags are not available: ['unknown_bag']"
        ),
    ):
      manager.get_custom_metadata(['unknown_bag'])

  def test_get_approx_size_to_be_loaded(self):
    global_cache = global_cache_lib.get_global_cache()
    global_cache.clear()

    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    bag0 = kd.attrs(kd.new(), x=1)
    bag1 = kd.attrs(kd.new(), a=1, b='hello world!')
    bag2 = kd.attrs(kd.new(), c=3.14)
    expected_bag0_size = bag0.get_approx_byte_size()
    expected_bag1_size = bag1.get_approx_byte_size()
    expected_bag2_size = bag2.get_approx_byte_size()
    self.assertGreater(expected_bag0_size, 0)
    self.assertGreater(expected_bag1_size, 0)
    self.assertGreater(expected_bag2_size, 0)

    manager.add_bags([
        BagToAdd('bag0', bag0, dependencies=()),
        BagToAdd('bag1', bag1, dependencies=('bag0',)),
        BagToAdd('bag2', bag2, dependencies=('bag1',)),
    ])

    # Right after add_bags(), all added bags are in the global cache, so loading
    # them requires 0 bytes to be loaded from disk.
    self.assertEqual(
        manager.get_approx_size_to_be_loaded(['bag0', 'bag1', 'bag2']),
        0,
    )

    # Clear the cache so all bags must be loaded from disk.
    global_cache.clear()
    self.assertEqual(manager.get_approx_size_to_be_loaded([]), 0)
    self.assertEqual(
        manager.get_approx_size_to_be_loaded(['bag0']),
        expected_bag0_size,
    )
    # Transitive dependencies are included (bag1 depends on bag0).
    self.assertEqual(
        manager.get_approx_size_to_be_loaded(['bag1']),
        expected_bag0_size + expected_bag1_size,
    )
    # Dependents are included when with_all_dependents=True.
    self.assertEqual(
        manager.get_approx_size_to_be_loaded(
            ['bag0'], with_all_dependents=True
        ),
        expected_bag0_size + expected_bag1_size + expected_bag2_size,
    )

    # Load bag0 into the cache; now loading bag1 only needs to load bag1 from
    # disk, while loading bag0 requires 0 bytes.
    manager.load_bags(['bag0'])
    self.assertEqual(manager.get_approx_size_to_be_loaded(['bag0']), 0)
    self.assertEqual(
        manager.get_approx_size_to_be_loaded(['bag1']),
        expected_bag1_size,
    )
    self.assertEqual(
        manager.get_approx_size_to_be_loaded(
            ['bag0'], with_all_dependents=True
        ),
        expected_bag1_size + expected_bag2_size,
    )

    # If bag_cache is None on the manager, cached bags in global_cache are not
    # used and all bags in the closure will be loaded from disk.
    manager.bag_cache = None
    self.assertEqual(
        manager.get_approx_size_to_be_loaded(['bag1']),
        expected_bag0_size + expected_bag1_size,
    )

    # Verify persistence with a new manager instance.
    global_cache.clear()
    manager2 = DataBagManager.create_from_dir(persistence_dir)
    self.assertEqual(
        manager2.get_approx_size_to_be_loaded(['bag1']),
        expected_bag0_size + expected_bag1_size,
    )

    # Verify legacy metadata without approx_byte_size returns None if that bag
    # needs to be loaded from disk, or succeeds if that bag is already in cache.
    manager2._metadata.data_bag_metadata[0].ClearField('approx_byte_size')
    self.assertIsNone(manager2.get_approx_size_to_be_loaded(['bag1']))
    manager.bag_cache = global_cache
    manager.load_bags(['bag0'])  # Populate cache without updating manager2.
    # Note that it is not None, and furthermore the size of bag0 is not included
    # in the result, because it's already loaded and in the cache.
    self.assertEqual(
        manager2.get_approx_size_to_be_loaded(['bag1']),
        expected_bag1_size,
    )
    global_cache.clear()
    # This is None because manager2 does not have bag0's approximate size in its
    # metadata, and because it does not have access to a cached bag0 anymore
    # (we cleared the cache).
    self.assertIsNone(manager2.get_approx_size_to_be_loaded(['bag1']))
    # Loading bag0 will backfill the size of bag0 in manager2's metadata, so we
    # can clear the cache and manager2 should still remember the size.
    manager2.load_bags(['bag0'])
    global_cache.clear()
    self.assertEqual(
        manager2.get_approx_size_to_be_loaded(['bag1']),
        expected_bag0_size + expected_bag1_size,
    )

    # Verify error for unknown bag.
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'bag_names must be a subset of get_available_bag_names().'
            " The following bags are not available: ['unknown_bag']"
        ),
    ):
      manager.get_approx_size_to_be_loaded(['unknown_bag'])

  def test_use_of_provided_file_system_interaction_object(self):
    # The assertions below check that the sequence of method names called on the
    # mocked file system are as expected. If that turns out to be a maintenance
    # burden, then we can just check that the *sets* of method calls are equal.
    # For the most part, we want to make sure that interactions with the file
    # system are happening via the provided object. The extract_bags case is the
    # most interesting one, because it involves interaction with two directories
    # via two different file system interaction objects.

    with self.subTest('EmptyInitialPersistenceDir'):
      persistence_dir = self.create_tempdir().full_path
      mocked_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      _ = DataBagManager.create_new(persistence_dir, fs=mocked_fs)
      method_names_called = [c[0] for c in mocked_fs.method_calls]
      self.assertEqual(
          method_names_called,
          [
              'exists',  # Check if persistence_dir exists.
              'glob',  # It does exist. Check if it is empty.
              # Check if the final filename for the metadata already exists. It
              # does not.
              'exists',
              'open',  # To write the metadata to a temp file with a unique name
              'rename',  # The temporary metadata file to the final one.
          ],
      )

    with self.subTest('NonEmptyInitialPersistenceDir'):
      persistence_dir = self.create_tempdir().full_path
      # Initialize the directory:
      _ = DataBagManager.create_new(persistence_dir)

      # Start a new manager with the already initialized persistence_dir.
      mocked_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      _ = DataBagManager.create_from_dir(persistence_dir, fs=mocked_fs)
      method_names_called = [c[0] for c in mocked_fs.method_calls]
      self.assertEqual(
          method_names_called,
          [
              'exists',  # Check if persistence_dir exists. It does.
              'glob',  # See whether it is empty. It is not.
              'glob',  # To find the latest metadata file.
              'open',  # To read the metadata.
          ],
      )

    with self.subTest('add_bags'):
      persistence_dir = self.create_tempdir().full_path
      mocked_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      manager = DataBagManager.create_new(persistence_dir, fs=mocked_fs)

      mocked_fs.reset_mock()
      manager.add_bags([BagToAdd('bag1', kd.bag(), dependencies=())])
      method_names_called = [c[0] for c in mocked_fs.method_calls]
      self.assertEqual(
          method_names_called,
          [
              # Check if the filename for the new bag already exists. It does
              # not.
              'exists',
              'open',  # To write the new bag.
              # Check if the final filename for the metadata already exists. It
              # does not.
              'exists',
              'open',  # To write the metadata to a temp file with a unique name
              'rename',  # The temporary metadata file to the final one.
          ],
      )

    with self.subTest('get_minimal_bag'):
      persistence_dir = self.create_tempdir().full_path
      manager = DataBagManager.create_new(persistence_dir, fs=mocked_fs)
      manager.add_bags([BagToAdd('bag1', kd.bag(), dependencies=())])
      manager.add_bags([BagToAdd('bag2', kd.bag(), dependencies=())])

      mocked_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      manager = DataBagManager.create_from_dir(persistence_dir, fs=mocked_fs)
      mocked_fs.reset_mock()
      manager.get_minimal_bag({'bag1', 'bag2'})
      method_names_called = [c[0] for c in mocked_fs.method_calls]
      self.assertEmpty(method_names_called)  # No bags are read from disk.
      global_cache_lib.get_global_cache().clear()
      manager.get_minimal_bag({'bag1', 'bag2'})
      method_names_called = [c[0] for c in mocked_fs.method_calls]
      self.assertEqual(method_names_called, ['open'] * 2)  # Read the two bags.

    # This is the most interesting subtest. The reason is that extract_bags()
    # uses two file system interaction objects: one for the original
    # persistence_dir, and one for the output_dir.
    with self.subTest('extract_bags'):
      persistence_dir = self.create_tempdir().full_path
      manager = DataBagManager.create_new(
          persistence_dir,
      )
      manager.add_bags([BagToAdd('bag1', kd.bag(), dependencies=())])

      original_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      manager = DataBagManager.create_from_dir(persistence_dir, fs=original_fs)
      original_fs.reset_mock()

      # Clear the global cache to force the loading of all bags from disk.
      global_cache_lib.get_global_cache().clear()

      output_dir = self.create_tempdir().full_path
      output_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      manager.extract_bags(
          bag_names=['bag1'], output_dir=output_dir, fs=output_fs
      )

      self.assertEqual(
          original_fs.method_calls,
          [
              mock.call.open(
                  os.path.join(
                      persistence_dir, manager._get_bag_filepath('bag1')
                  ),
                  'rb',
              )
          ],
      )

      output_fs_method_names_called = [c[0] for c in output_fs.method_calls]
      output_fs_method_calls_arg_0 = [c[1][0] for c in output_fs.method_calls]
      # All the calls to the output_fs are for the output_dir:
      self.assertEqual(
          [
              arg0.startswith(output_dir)
              for arg0 in output_fs_method_calls_arg_0
          ],
          [True] * len(output_fs.method_calls),
      )
      self.assertEqual(
          output_fs_method_names_called,
          [
              # For nice error messages, `manager` does the following:
              'exists',  # Check if output_dir exists. It does.
              'glob',  # Check if output_dir is empty. It is.
              # The implementation goes ahead and creates a new manager, which
              # will do all the following:
              'exists',  # Check if the output_dir exists. It does.
              'glob',  # Check if output_dir is empty. It is.
              'exists',  # Check if the metadata file already exists. It doesn't
              'open',  # To write the metadata to a temp file with a unique name
              'rename',  # The temporary metadata file to the final one.
              # The new manager adds one bag. It calls the methods documented in
              # the sub-test `add_bags` above.
              *['exists', 'open', 'exists', 'open', 'rename'],
          ],
      )

    with self.subTest('create_branch'):
      persistence_dir = self.create_tempdir().full_path
      manager = DataBagManager.create_new(
          persistence_dir,
      )
      manager.add_bags([BagToAdd('bag1', kd.bag(), dependencies=())])

      original_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      manager = DataBagManager.create_from_dir(persistence_dir, fs=original_fs)
      original_fs.reset_mock()

      output_dir = self.create_tempdir().full_path
      output_fs = mock.Mock(wraps=kd.file_io.FileSystemInteraction())
      manager.create_branch(
          bag_names=['bag1'], output_dir=output_dir, fs=output_fs
      )

      self.assertEmpty(original_fs.method_calls)  # No bags are copied/read.

      output_fs_method_names_called = [c[0] for c in output_fs.method_calls]
      output_fs_method_calls_arg_0 = [c[1][0] for c in output_fs.method_calls]
      # All the calls to the output_fs are for the output_dir:
      self.assertEqual(
          [
              arg0.startswith(output_dir)
              for arg0 in output_fs_method_calls_arg_0
          ],
          [True] * len(output_fs.method_calls),
      )
      self.assertEqual(
          output_fs_method_names_called,
          [
              # For nice error messages, `manager` does the following:
              'exists',  # Check if output_dir exists. It does.
              'glob',  # Check if output_dir is empty. It is.
              # The implementation goes ahead and writes the new metadata file:
              'exists',
              'open',
              'rename',
          ],
      )

  def test_get_minimal_bag_with_wrong_name(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    with self.assertRaisesRegex(
        ValueError,
        re.escape("The following bags are not available: ['bag1']"),
    ):
      manager.get_minimal_bag(['bag1'])

  def test_add_bag_with_conflicting_name(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    manager.add_bags([BagToAdd('', kd.bag(), dependencies=tuple())])
    with self.assertRaisesRegex(
        ValueError,
        "A bag with name '' was already added.",
    ):
      manager.add_bags([BagToAdd('', kd.bag(), dependencies=tuple())])

    manager.add_bags([BagToAdd('bag1', kd.bag(), dependencies=())])
    with self.assertRaisesRegex(
        ValueError,
        "A bag with name 'bag1' was already added.",
    ):
      manager.add_bags([BagToAdd('bag1', kd.bag(), dependencies=())])

  def test_add_bag_with_invalid_dependencies(self):
    persistence_dir = os.path.join(self.create_tempdir().full_path, 'fresh_dir')
    manager = DataBagManager.create_new(persistence_dir)
    with self.assertRaisesRegex(
        ValueError,
        "A dependency on a bag with name 'non_existent_bag' is invalid, because"
        ' such a bag was not added before.',
    ):
      manager.add_bags(
          [BagToAdd('bag1', kd.bag(), dependencies=('non_existent_bag',))]
      )

    # The dependency graph is a DAG, so self-cycles are not allowed:
    with self.assertRaisesRegex(
        ValueError,
        "A dependency on a bag with name 'bag1' is invalid, because such a bag"
        ' was not added before.',
    ):
      manager.add_bags([BagToAdd('bag1', kd.bag(), dependencies=('bag1',))])

  def test_get_minimal_bag_with_empty_bag_names(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    kd.testing.assert_equal(
        manager.get_minimal_bag(bag_names=[]), kd.bag()
    )

  def test_get_minimal_bag_with_unknown_bag_names(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'bag_names must be a subset of get_available_bag_names(). The'
            " following bags are not available: ['bar', 'foo']"
        ),
    ):
      _ = manager.get_minimal_bag(bag_names=['foo', 'bar'])

  def test_extract_bags_with_empty_bag_names(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    output_dir = self.create_tempdir().full_path
    manager.extract_bags(bag_names=[], output_dir=output_dir)
    extracted_manager = DataBagManager.create_from_dir(output_dir)
    self.assertEqual(extracted_manager.get_available_bag_names(), set())
    self.assert_equivalent_bags(
        extracted_manager.get_minimal_bag(set()), kd.bag()
    )

  def test_extract_bags_with_unknown_bag_names(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    output_dir = self.create_tempdir().full_path
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'bag_names must be a subset of get_available_bag_names(). The'
            " following bags are not available: ['bar', 'foo']"
        ),
    ):
      manager.extract_bags(bag_names=['foo', 'bar'], output_dir=output_dir)

  def test_extract_bags_with_non_empty_output_dir(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    tempdir = self.create_tempdir()
    tempdir.create_file()  # Non-empty.
    output_dir = tempdir.full_path
    with self.assertRaisesRegex(
        ValueError,
        'The output_dir must be empty or not exist yet.',
    ):
      manager.extract_bags(bag_names=[], output_dir=output_dir)

  # This test is similar to test_typical_usage above, but it adds all the bags
  # in one go, instead of adding them one by one.
  def test_add_bags_in_one_go(self):
    persistence_dir = os.path.join(self.create_tempdir().full_path, 'bags')
    manager = DataBagManager.create_new(persistence_dir)

    o = kd.new(a=1, b=2, c=3)
    bag0 = o.get_bag()
    bag1 = kd.attrs(o, c=4, d=5, e=6)
    bag2 = kd.attrs(o, e=7, f=8)
    bag3 = kd.attrs(o, d=9, g=10, h=11)
    bag4 = kd.attrs(o, i=12, j=13)
    manager.add_bags([
        dbm.BagToAdd(bag_name='bag0', bag=bag0, dependencies=()),
        dbm.BagToAdd(bag_name='bag1', bag=bag1, dependencies=('bag0',)),
        dbm.BagToAdd(bag_name='bag2', bag=bag2, dependencies=('bag1',)),
        dbm.BagToAdd(bag_name='bag3', bag=bag3, dependencies=('bag1',)),
        dbm.BagToAdd(bag_name='bag4', bag=bag4, dependencies=('bag0',)),
    ])

    # Each of the following subtests will initialize a new manager from the same
    # persistence_dir that was populated above.

    with self.subTest('InitializeFromPersistenceDir'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assertEqual(
          manager.get_available_bag_names(),
          {'bag0', 'bag1', 'bag2', 'bag3', 'bag4'},
      )
      self.assert_equivalent_bags(manager.get_minimal_bag(set()), kd.bag())
      self.assertEqual(manager._metadata.version, '1.0.0')

    with self.subTest('LoadAllBags'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag(manager.get_available_bag_names()),
          kd.bags.updated(bag0, bag1, bag2, bag3, bag4),
      )

    with self.subTest('LoadsAllTransitiveDependencies'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag3'}),
          kd.bags.updated(bag0, bag1, bag3),
      )

    with self.subTest('LoadsAllTransitiveDependents'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(
          manager.get_minimal_bag({'bag1'}, with_all_dependents=True),
          kd.bags.updated(bag0, bag1, bag2, bag3),  # bag4 is not loaded
      )

    with self.subTest('LoadEmptySetOfBagNames'):
      manager = DataBagManager.create_from_dir(persistence_dir)
      self.assert_equivalent_bags(manager.get_minimal_bag({}), kd.bag())
      self.assert_equivalent_bags(
          manager.get_minimal_bag({}, with_all_dependents=True), kd.bag()
      )

  def test_add_bags_with_wrong_dependencies(self):
    persistence_dir = os.path.join(self.create_tempdir().full_path, 'bags')
    manager = DataBagManager.create_new(persistence_dir)

    o = kd.new(a=1, b=2, c=3)
    bag0 = o.get_bag()
    bag1 = kd.attrs(o, c=4, d=5, e=6)
    bag2 = kd.attrs(o, e=7, f=8)
    bag3 = kd.attrs(o, d=9, g=10, h=11)
    bag4 = kd.attrs(o, i=12, j=13)

    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            "A dependency on a bag with name 'bag2' is invalid, because such a"
            ' bag was not added before.'
        ),
    ):
      manager.add_bags([
          dbm.BagToAdd(bag_name='bag0', bag=bag0, dependencies=()),
          # bag1 depends on bag2, but bag2 is not added yet.
          dbm.BagToAdd(bag_name='bag1', bag=bag1, dependencies=('bag2',)),
          dbm.BagToAdd(bag_name='bag2', bag=bag2, dependencies=('bag1',)),
          dbm.BagToAdd(bag_name='bag3', bag=bag3, dependencies=('bag1',)),
          dbm.BagToAdd(bag_name='bag4', bag=bag4, dependencies=('bag0',)),
      ])

  def test_create_branch(self):
    entity = kd.new()

    trunk_dir = self.create_tempdir().full_path
    trunk_manager = DataBagManager.create_new(trunk_dir)
    trunk_manager.add_bags([
        dbm.BagToAdd(
            bag_name='trunk1', bag=kd.attrs(entity, a=1), dependencies=()
        ),
        dbm.BagToAdd(
            bag_name='trunk2',
            bag=kd.attrs(entity, a=2),
            dependencies=('trunk1',),
        ),
        dbm.BagToAdd(
            bag_name='trunk3',
            bag=kd.attrs(entity, a=3),
            dependencies=('trunk2',),
        ),
    ])
    ls_trunk_dir_before_branch = os.listdir(trunk_dir)

    branch_dir = self.create_tempdir().full_path
    trunk_manager.create_branch(
        bag_names=['trunk2'], with_all_dependents=True, output_dir=branch_dir
    )
    # Only the metadata file is created. No bag files are copied.
    self.assertEqual(os.listdir(branch_dir), ['metadata-000000000000.pb'])
    branch_manager = DataBagManager.create_from_dir(branch_dir)
    self.assertEqual(
        branch_manager.get_available_bag_names(),
        {'trunk1', 'trunk2', 'trunk3'},
    )
    kd.testing.assert_equal(
        branch_manager.get_minimal_bag(
            branch_manager.get_available_bag_names()
        ),
        trunk_manager.get_minimal_bag(branch_manager.get_available_bag_names()),
    )

    # Changes to the branch are not reflected in the trunk.
    branch_manager.add_bags([
        dbm.BagToAdd(
            bag_name='branch1',
            bag=kd.attrs(entity, a=4),
            dependencies=('trunk2',),
        ),
    ])
    self.assertEqual(
        branch_manager.get_available_bag_names(),
        {'trunk1', 'trunk2', 'trunk3', 'branch1'},
    )
    self.assertEqual(
        trunk_manager.get_available_bag_names(),
        {'trunk1', 'trunk2', 'trunk3'},  # branch1 is not available
    )
    self.assertEqual(
        DataBagManager.create_from_dir(trunk_dir).get_available_bag_names(),
        {'trunk1', 'trunk2', 'trunk3'},  # branch1 is not available
    )
    self.assertEqual(os.listdir(trunk_dir), ls_trunk_dir_before_branch)
    ls_branch_dir_before_trunk_changes = os.listdir(branch_dir)

    # Changes to the trunk are not reflected in the branch.
    trunk_manager.add_bags([
        dbm.BagToAdd(
            bag_name='trunk4',
            bag=kd.attrs(entity, a=5),
            dependencies=('trunk3',),
        ),
    ])
    self.assertEqual(
        trunk_manager.get_available_bag_names(),
        {'trunk1', 'trunk2', 'trunk3', 'trunk4'},
    )
    self.assertEqual(
        branch_manager.get_available_bag_names(),
        {
            'trunk1',
            'trunk2',
            'trunk3',
            'branch1',
        },  # trunk4 is not available
    )
    self.assertEqual(
        DataBagManager.create_from_dir(branch_dir).get_available_bag_names(),
        {'trunk1', 'trunk2', 'trunk3', 'branch1'},
    )
    self.assertEqual(os.listdir(branch_dir), ls_branch_dir_before_trunk_changes)

    # Branches can be re-branched. Modifications to them do not affect their
    # ancestors in the branching tree.
    ls_trunk_dir_before_twig = os.listdir(trunk_dir)
    ls_branch_dir_before_twig = os.listdir(branch_dir)
    twig_dir = os.path.join(self.create_tempdir().full_path, 'twig')
    branch_manager.create_branch(
        bag_names=['branch1'], output_dir=twig_dir, fs=branch_manager._fs
    )
    self.assertEqual(os.listdir(twig_dir), ['metadata-000000000000.pb'])
    twig_manager = DataBagManager.create_from_dir(twig_dir)
    self.assertEqual(
        twig_manager.get_available_bag_names(),
        # trunk3 is not included because it is not a dependency of branch1, and
        # we did not request with_all_dependents=True when creating the twig.
        {'trunk1', 'trunk2', 'branch1'},
    )
    kd.testing.assert_equivalent(
        twig_manager.get_minimal_bag(twig_manager.get_available_bag_names()),
        kd.attrs(entity, a=4),
    )
    twig_manager.add_bags([
        dbm.BagToAdd(
            bag_name='twig1',
            bag=kd.attrs(entity, a=6),
            dependencies=('trunk2',),
        ),
    ])
    self.assertEqual(
        twig_manager.get_available_bag_names(),
        {'trunk1', 'trunk2', 'branch1', 'twig1'},
    )
    self.assertEqual(os.listdir(trunk_dir), ls_trunk_dir_before_twig)
    self.assertEqual(os.listdir(branch_dir), ls_branch_dir_before_twig)

    # Test that the default value of the with_all_dependents argument is False.
    another_branch_dir = self.create_tempdir().full_path
    trunk_manager.create_branch(
        bag_names=['trunk1'], output_dir=another_branch_dir
    )
    another_branch_manager = DataBagManager.create_from_dir(another_branch_dir)
    self.assertEqual(
        another_branch_manager.get_available_bag_names(),
        {'trunk1'},  # trunk2 and trunk3 are not available
    )

  def test_create_branch_with_invalid_bag_names(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'bag_names must be a subset of get_available_bag_names(). The'
            " following bags are not available: ['bar', 'foo']"
        ),
    ):
      manager.create_branch(
          bag_names=['foo', 'bar'], output_dir=self.create_tempdir().full_path
      )

    manager.add_bags([
        dbm.BagToAdd(bag_name='foo', bag=kd.bag(), dependencies=()),
        dbm.BagToAdd(bag_name='bar', bag=kd.bag(), dependencies=('foo',)),
    ])
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'bag_names must be a subset of get_available_bag_names(). The'
            " following bags are not available: ['baz']"
        ),
    ):
      manager.create_branch(
          bag_names=['foo', 'baz'], output_dir=self.create_tempdir().full_path
      )

  def test_create_branch_with_non_empty_output_dir(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    tempdir = self.create_tempdir()
    tempdir.create_file()  # Non-empty.
    output_dir = tempdir.full_path
    with self.assertRaisesRegex(
        ValueError,
        'The output_dir must be empty or not exist yet.',
    ):
      manager.create_branch(bag_names=[], output_dir=output_dir)

  def test_basic_concurrent_readers_writers(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        dbm.BagToAdd(
            bag_name='bag1', bag=kd.attrs(kd.new(), a=1), dependencies=()
        ),
    ])

    another_manager = DataBagManager.create_from_dir(persistence_dir)
    another_manager.add_bags([
        dbm.BagToAdd(
            bag_name='bag2', bag=kd.attrs(kd.new(), a=2), dependencies=('bag1',)
        ),
    ])

    # The write operation of `another_manager` is not propagated to `manager`.
    self.assertEqual(manager.get_available_bag_names(), {'bag1'})
    with self.assertRaisesRegex(
        ValueError,
        re.escape("The following bags are not available: ['bag2']"),
    ):
      manager.get_minimal_bag({'bag2'})

    # Concurrent writes are detected and prevented.
    with self.assertRaisesRegex(
        ValueError,
        'While attemping to commit update 2, we detected that it is already'
        ' present in the destination directory',
    ):
      manager.add_bags([
          dbm.BagToAdd(
              bag_name='bag3', bag=kd.attrs(kd.new(), a=3), dependencies=()
          ),
      ])

    # The attempt to add bag3 failed. Write operations are transactional, so
    # bag3 is not available.
    self.assertEqual(manager.get_available_bag_names(), {'bag1'})

  def test_keyboard_interrupt_during_add_bags(self):
    fs_factory = kd.file_io.get_default_file_system_interaction

    def rename_then_keyboard_interrupt(
        frompath,
        topath,
        overwrite: bool = False,
    ):
      fs_factory().rename(frompath, topath, overwrite)
      raise KeyboardInterrupt()

    def no_rename_only_keyboard_interrupt(
        frompath,
        topath,
        overwrite: bool = False,
    ):
      del frompath, topath, overwrite  # Unused.
      raise KeyboardInterrupt()

    fs_rename_then_keyboard_interrupt = fs_factory()
    fs_rename_then_keyboard_interrupt.rename = rename_then_keyboard_interrupt  # pyrefly: ignore[bad-assignment]

    fs_no_rename_only_keyboard_interrupt = fs_factory()
    fs_no_rename_only_keyboard_interrupt.rename = (
        no_rename_only_keyboard_interrupt  # pyrefly: ignore[bad-assignment]
    )

    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir, fs=fs_factory())
    bag1 = kd.attrs(kd.new(), a=1)
    manager.add_bags([
        dbm.BagToAdd(bag_name='bag1', bag=bag1, dependencies=()),
    ])
    available_bag_names = manager.get_available_bag_names()

    manager._fs = fs_no_rename_only_keyboard_interrupt
    with self.assertRaises(KeyboardInterrupt):
      manager.add_bags([
          dbm.BagToAdd(
              bag_name='bag2', bag=kd.attrs(kd.new(), a=3), dependencies=()
          ),
      ])
    # The state of the manager is not changed. Adding bags is transactional, so
    # nothing is added when there is an error.
    self.assertEqual(manager.get_available_bag_names(), available_bag_names)

    # add_bags() is transactional, so if one bag fails to be added, then none of
    # them are added.
    with self.assertRaises(KeyboardInterrupt):
      manager.add_bags([
          dbm.BagToAdd(
              bag_name='bag3',
              bag=kd.attrs(kd.new(), a=4),
              dependencies=('bag1',),
          ),
          dbm.BagToAdd(
              bag_name='bag4',
              bag=kd.attrs(kd.new(), a=5),
              dependencies=('bag3',),
          ),
      ])
    self.assertEqual(manager.get_available_bag_names(), available_bag_names)

    manager._fs = fs_rename_then_keyboard_interrupt
    with self.assertRaises(KeyboardInterrupt):
      manager.add_bags([
          dbm.BagToAdd(
              bag_name='bag5', bag=kd.attrs(kd.new(), a=2), dependencies=()
          ),
      ])
    # The update was successfully committed to disk, but the manager's state
    # was not updated to the new revision.
    self.assertEqual(manager.get_available_bag_names(), available_bag_names)

    # Because the update was successfully committed to disk, but the manager's
    # state was not updated to the new revision, the manager cannot perform
    # further write operations.
    bag6 = kd.attrs(kd.new(), a=6)
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'While attemping to commit update 2, we detected that it is already'
            ' present in the destination directory'
        ),
    ):
      manager.add_bags([
          dbm.BagToAdd(bag_name='bag6', bag=bag6, dependencies=()),
      ])

    # But the manager can still perform reads, but at 1 version behind the
    # latest revision.
    kd.testing.assert_equivalent(
        manager.get_minimal_bag({'bag1'}),
        bag1,
    )

    # And the manager can be branched, and the update can be applied to the
    # branch.
    manager._fs = fs_factory()  # Don't raise on rename anymore.
    branch_dir = self.create_tempdir().full_path
    manager.create_branch(
        set(), with_all_dependents=True, output_dir=branch_dir
    )
    branch_manager = DataBagManager.create_from_dir(branch_dir)
    branch_manager.add_bags([
        dbm.BagToAdd(bag_name='bag6', bag=bag6, dependencies=()),
    ])
    kd.testing.assert_equivalent(
        branch_manager.get_minimal_bag({'bag6'}),
        bag6,
    )

  def test_load_bags(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    o = kd.new(a=1, b=2)
    bag0 = o.get_bag()
    bag1 = kd.attrs(o, b=3, c=4)
    bag2 = kd.attrs(o, c=5, d=6)

    # bag1 depends on bag0
    # bag2 depends on bag1
    manager.add_bags([
        BagToAdd('bag0', bag0, dependencies=()),
        BagToAdd('bag1', bag1, dependencies=('bag0',)),
        BagToAdd('bag2', bag2, dependencies=('bag1',)),
    ])

    # Test loading bag1 (should load bag0 and bag1, but not bag2)
    loaded_bags = manager.load_bags(['bag1'])
    self.assertEqual(set(loaded_bags.keys()), {'bag0', 'bag1'})
    self.assert_equivalent_bags(loaded_bags['bag0'], bag0)
    self.assert_equivalent_bags(loaded_bags['bag1'], bag1)

    # Test loading bag1 with all dependents (should load bag0, bag1, and bag2)
    loaded_bags_with_deps = manager.load_bags(
        ['bag1'], with_all_dependents=True
    )
    self.assertEqual(
        set(loaded_bags_with_deps.keys()), {'bag0', 'bag1', 'bag2'}
    )
    self.assert_equivalent_bags(loaded_bags_with_deps['bag0'], bag0)
    self.assert_equivalent_bags(loaded_bags_with_deps['bag1'], bag1)
    self.assert_equivalent_bags(loaded_bags_with_deps['bag2'], bag2)

  def test_calling_constructor_directly_raises(self):
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'please do not call the DataBagManager'
            ' constructor directly; use the class factory methods create_new()'
            ' or create_from_dir() instead'
        ),
    ):
      DataBagManager(
          internal_call=object(),
          persistence_dir=self.create_tempdir().full_path,
          fs=kd.file_io.FileSystemInteraction(),
          metadata=metadata_pb2.DataBagManagerMetadata(),
      )

  def test_create_new_with_non_empty_dir(self):
    persistence_dir = self.create_tempdir().full_path
    with open(os.path.join(persistence_dir, 'foo'), 'w') as f:
      f.write('bar')
    with self.assertRaisesRegex(
        ValueError,
        re.escape('the persistence_dir must be empty or not exist yet. Got'),
    ):
      DataBagManager.create_new(persistence_dir)

  def test_create_from_dir_with_non_existent_dir(self):
    persistence_dir = os.path.join(
        self.create_tempdir().full_path, 'non_existent_dir'
    )
    with self.assertRaisesRegex(
        ValueError,
        re.escape('the persistence_dir does not exist. Got'),
    ):
      DataBagManager.create_from_dir(persistence_dir)

  def test_create_from_dir_with_empty_dir(self):
    persistence_dir = self.create_tempdir().full_path
    with self.assertRaisesRegex(
        ValueError,
        re.escape('the persistence_dir must not be empty. Got'),
    ):
      DataBagManager.create_from_dir(persistence_dir)

  def test_global_cache_entry_size_estimates(self):
    global_cache = global_cache_lib.get_global_cache()

    # Clear the global cache to start with a clean slate.
    global_cache.clear()

    bag1 = kd.attrs(kd.new(), a=1, b='hello world!')

    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        dbm.BagToAdd(bag_name='bag1', bag=bag1, dependencies=()),
    ])

    # We added a new bag from memory, which is serialized and written to the
    # persistence dir. It is associated in the global cache with the proper
    # size estimate.
    key = f'bag_name:bag1 filepath:{manager._get_bag_filepath("bag1")}'
    value_and_metadata = global_cache._cache[key]
    self.assertIs(value_and_metadata.value, bag1)
    self.assertEqual(
        value_and_metadata.metadata.num_bytes_estimate,
        len(key) + bag1.get_approx_byte_size(),
    )

    # Clear the global cache to force loading from the persistence dir.
    global_cache.clear()

    # Load the bag from the persistence dir.
    manager.get_minimal_bag({'bag1'})
    value_and_metadata = global_cache._cache[key]
    # The value is a different object in memory, but it is equivalent to the
    # original bag.
    self.assertIsNot(value_and_metadata.value, bag1)
    kd.testing.assert_equal(value_and_metadata.value, bag1)
    # The size estimate is the same as when we added the bag to the cache.
    self.assertEqual(
        value_and_metadata.metadata.num_bytes_estimate,
        len(key) + bag1.get_approx_byte_size(),
    )

  def test_approx_byte_size_computed_in_parallel_once_and_reused_on_load(self):
    global_cache = global_cache_lib.get_global_cache()
    global_cache.clear()

    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)

    bags = [
        kd.attrs(kd.new(), a=i)
        for i in range(3)
    ]
    orig_get_approx_byte_size = kd.types.DataBag.get_approx_byte_size
    barrier = threading.Barrier(len(bags), timeout=5.0)
    mock_get_size = mock.MagicMock(side_effect=orig_get_approx_byte_size)

    def synced_get_approx_byte_size(self_bag):
      barrier.wait()
      return mock_get_size(self_bag)

    with mock.patch.object(
        kd.types.DataBag,
        'get_approx_byte_size',
        new=synced_get_approx_byte_size,
    ):
      manager.add_bags([
          dbm.BagToAdd(bag_name=f'bag{i}', bag=bag, dependencies=())
          for i, bag in enumerate(bags)
      ])
      # Barrier succeeded (so all 3 ran concurrently), and get_approx_byte_size
      # was called exactly once per bag (reused for both metadata and cache).
      self.assertEqual(mock_get_size.call_count, 3)
      self.assertCountEqual(
          [call.args[0].fingerprint for call in mock_get_size.call_args_list],
          [bag.fingerprint for bag in bags],
      )

      # Force loading from disk: since approx_byte_size is in metadata,
      # get_approx_byte_size must not be called at all when loading.
      global_cache.clear()
      mock_get_size.reset_mock()
      manager.load_bags({'bag0', 'bag1', 'bag2'})
      mock_get_size.assert_not_called()

      # If legacy metadata does not have approx_byte_size set, loading computes
      # get_approx_byte_size in parallel once per bag missing size, saves it in
      # metadata, and uses it for caching without triggering a disk write.
      manager._metadata.data_bag_metadata[0].ClearField('approx_byte_size')
      manager._metadata.data_bag_metadata[1].ClearField('approx_byte_size')
      barrier = threading.Barrier(1, timeout=5.0)
      manager.add_bags(
          [dbm.BagToAdd(bag_name='empty_bag', bag=kd.bag(), dependencies=())]
      )
      global_cache.clear()
      mock_get_size.reset_mock()
      files_before_load = set(os.listdir(persistence_dir))

      barrier = threading.Barrier(2, timeout=5.0)
      loaded_bags = manager.load_bags({'bag0', 'bag1', 'bag2'})
      self.assertCountEqual(
          [call.args[0].fingerprint for call in mock_get_size.call_args_list],
          [loaded_bags['bag0'].fingerprint, loaded_bags['bag1'].fingerprint],
      )
      self.assertEqual(
          manager._metadata.data_bag_metadata[0].approx_byte_size,
          orig_get_approx_byte_size(bags[0]),
      )
      self.assertEqual(
          manager._metadata.data_bag_metadata[1].approx_byte_size,
          orig_get_approx_byte_size(bags[1]),
      )
      # No write to disk was triggered by reading/loading.
      self.assertEqual(set(os.listdir(persistence_dir)), files_before_load)
      self.assertFalse(
          DataBagManager.create_from_dir(persistence_dir)
          ._metadata.data_bag_metadata[0]
          .HasField('approx_byte_size')
      )

      # Subsequent loads from disk reuse the backfilled approx_byte_size from
      # metadata without calling get_approx_byte_size again.
      global_cache.clear()
      mock_get_size.reset_mock()
      manager.load_bags({'bag0', 'bag1', 'bag2'})
      mock_get_size.assert_not_called()

      # Adding a new bag persists the updated metadata (including the backfilled
      # byte sizes) to disk.
      bag3 = kd.attrs(kd.new(), a=3)
      barrier = threading.Barrier(1, timeout=5.0)
      manager.add_bags(
          [dbm.BagToAdd(bag_name='bag3', bag=bag3, dependencies=())]
      )
      global_cache.clear()
      mock_get_size.reset_mock()
      new_manager = DataBagManager.create_from_dir(persistence_dir)
      new_manager.load_bags({'bag0', 'bag1', 'bag2', 'bag3'})
      mock_get_size.assert_not_called()

  def test_parallelism_passed_to_thread_pool_executor_writing(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    bag1 = kd.attrs(kd.new(), a=1)
    with mock.patch.object(
        concurrent.futures,
        'ThreadPoolExecutor',
        wraps=concurrent.futures.ThreadPoolExecutor,
    ) as mock_executor:
      manager.add_bags(
          [dbm.BagToAdd(bag_name='bag1', bag=bag1, dependencies=())]
      )
      mock_executor.assert_called_once_with(max_workers=dbm._PARALLELISM)

  def test_parallelism_passed_to_thread_pool_executor_reading(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    bag1 = kd.attrs(kd.new(), a=1)
    manager.add_bags([dbm.BagToAdd(bag_name='bag1', bag=bag1, dependencies=())])

    # Clear the global cache to force loading from disk.
    global_cache_lib.get_global_cache().clear()

    manager = DataBagManager.create_from_dir(persistence_dir)
    with mock.patch.object(
        concurrent.futures,
        'ThreadPoolExecutor',
        wraps=concurrent.futures.ThreadPoolExecutor,
    ) as mock_executor:
      manager.get_minimal_bag({'bag1'})
      mock_executor.assert_called_once_with(max_workers=dbm._PARALLELISM)

  def test_disable_bag_cache(self):
    # Clear the global cache to start with a clean slate.
    global_cache = global_cache_lib.get_global_cache()
    global_cache.clear()

    # Create a DataBagManager instance with bag_cache set to None.
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.bag_cache = None  # Disable caching.

    # Add a bag to the manager.
    bag1 = kd.attrs(kd.new(), a=1, b='hello world!')
    manager.add_bags([
        dbm.BagToAdd(bag_name='bag1', bag=bag1, dependencies=()),
    ])

    # Verify that the bag is not stored in the global cache.
    self.assertEqual(global_cache.get_total_bytes_of_entries_in_cache(), 0)

    # Load the bag from the persistence dir.
    loaded_bag1 = manager.get_minimal_bag({'bag1'})
    kd.testing.assert_equivalent(loaded_bag1, bag1)

    # Verify that the global cache is still empty.
    self.assertEqual(global_cache.get_total_bytes_of_entries_in_cache(), 0)

  def test_keep_only_bags_append_only_preserves_deps_readers_and_branches(self):
    root_dir = self.create_tempdir().full_path
    persistence_dir = os.path.join(root_dir, 'bags')
    branch_dir = os.path.join(root_dir, 'branch')
    o = kd.new(a=1)
    bag0 = o.get_bag()
    bag1 = kd.attrs(o, b=2)
    bag2 = kd.new(c=3).get_bag()
    bag3 = kd.new(d=4).get_bag()
    custom_meta = any_pb2.Any()
    custom_meta.Pack(metadata_pb2.DataBagMetadata(name='bag2-meta'))

    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        BagToAdd('bag0', bag0, dependencies=()),
        BagToAdd('bag1', bag1, dependencies=('bag0',)),
        BagToAdd('bag2', bag2, dependencies=(), custom_metadata=custom_meta),
        BagToAdd('bag3', bag3, dependencies=('bag2',)),
    ])
    existing_reader = DataBagManager.create_from_dir(persistence_dir)
    manager.create_branch({'bag1'}, output_dir=branch_dir)
    files_before = set(os.listdir(persistence_dir))

    # Passing only the leaf retains its transitive dependency `bag2` too.
    manager.keep_only_bags(['bag3', 'bag3'])

    self.assertEqual(manager.get_available_bag_names(), {'bag2', 'bag3'})
    self.assertEqual(
        manager.canonical_topological_sorting({'bag3', 'bag2'}),
        ['bag2', 'bag3'],
    )
    self.assertEqual(
        manager.get_custom_metadata({'bag2'}), {'bag2': custom_meta}
    )
    # Storage stays append-only: all prior bag and metadata files remain.
    files_after = set(os.listdir(persistence_dir))
    self.assertContainsSubset(files_before, files_after)
    self.assertLen(files_after - files_before, 1)

    reopened = DataBagManager.create_from_dir(persistence_dir)
    self.assertEqual(reopened.get_available_bag_names(), {'bag2', 'bag3'})
    self.assert_equivalent_bags(
        reopened.get_minimal_bag({'bag3'}), kd.bags.updated(bag2, bag3)
    )

    # Clear the global cache so already-open reader and branch read from disk.
    global_cache_lib.get_global_cache().clear()
    self.assert_equivalent_bags(
        existing_reader.get_minimal_bag({'bag1'}), kd.bags.updated(bag0, bag1)
    )
    branch_manager = DataBagManager.create_from_dir(branch_dir)
    self.assert_equivalent_bags(
        branch_manager.get_minimal_bag({'bag1'}), kd.bags.updated(bag0, bag1)
    )

  def test_keep_only_bags_keeps_transitive_deps_and_drops_dependents(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        BagToAdd('bag0', kd.new(a=1).get_bag(), dependencies=()),
        BagToAdd('bag1', kd.new(b=2).get_bag(), dependencies=('bag0',)),
        BagToAdd('bag2', kd.new(c=3).get_bag(), dependencies=('bag1',)),
        BagToAdd('bag3', kd.new(d=4).get_bag(), dependencies=('bag2',)),
    ])

    manager.keep_only_bags(['bag2'])

    expected = {'bag0', 'bag1', 'bag2'}
    self.assertEqual(manager.get_available_bag_names(), expected)
    reopened = DataBagManager.create_from_dir(persistence_dir)
    self.assertEqual(reopened.get_available_bag_names(), expected)

  def test_keep_only_bags_noop_and_empty(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        BagToAdd('bag0', kd.new(a=1).get_bag(), dependencies=()),
        BagToAdd('bag1', kd.new(b=2).get_bag(), dependencies=('bag0',)),
    ])
    files_before = set(os.listdir(persistence_dir))

    manager.keep_only_bags(['bag1'])
    self.assertEqual(set(os.listdir(persistence_dir)), files_before)

    manager.keep_only_bags([])
    self.assertEqual(manager.get_available_bag_names(), set())
    reopened = DataBagManager.create_from_dir(persistence_dir)
    self.assertEqual(reopened.get_available_bag_names(), set())

    files_empty = set(os.listdir(persistence_dir))
    manager.keep_only_bags([])
    self.assertEqual(set(os.listdir(persistence_dir)), files_empty)

  def test_keep_only_bags_unknown_bag_raises(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        BagToAdd('bag0', kd.new(a=1).get_bag(), dependencies=()),
        BagToAdd('bag1', kd.new(b=2).get_bag(), dependencies=('bag0',)),
    ])
    files_before = set(os.listdir(persistence_dir))

    with self.assertRaisesRegex(
        ValueError, re.escape("following bags are not available: ['missing']")
    ):
      manager.keep_only_bags({'bag1', 'missing'})

    self.assertEqual(manager.get_available_bag_names(), {'bag0', 'bag1'})
    self.assertEqual(set(os.listdir(persistence_dir)), files_before)

  def test_keep_only_bags_concurrent_writer_conflict(self):
    persistence_dir = self.create_tempdir().full_path
    manager1 = DataBagManager.create_new(persistence_dir)
    manager1.add_bags(
        [BagToAdd('bag0', kd.new(a=1).get_bag(), dependencies=())]
    )
    manager2 = DataBagManager.create_from_dir(persistence_dir)

    manager1.add_bags(
        [BagToAdd('bag1', kd.new(b=2).get_bag(), dependencies=())]
    )
    with self.assertRaisesRegex(ValueError, 'already present'):
      manager2.keep_only_bags([])
    self.assertEqual(manager2.get_available_bag_names(), {'bag0'})

  def test_keep_only_bags_readd_same_name_with_cache(self):
    global_cache_lib.get_global_cache().clear()
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    bag_v1 = kd.new(a=1).get_bag()
    bag_v2 = kd.new(a=2).get_bag()

    manager.add_bags([BagToAdd('bag0', bag_v1, dependencies=())])
    existing_reader = DataBagManager.create_from_dir(persistence_dir)
    self.assert_equivalent_bags(manager.get_minimal_bag({'bag0'}), bag_v1)

    manager.keep_only_bags([])
    manager.add_bags([BagToAdd('bag0', bag_v2, dependencies=())])
    self.assert_equivalent_bags(manager.get_minimal_bag({'bag0'}), bag_v2)
    self.assert_equivalent_bags(
        existing_reader.get_minimal_bag({'bag0'}), bag_v1
    )
    reopened = DataBagManager.create_from_dir(persistence_dir)
    self.assert_equivalent_bags(reopened.get_minimal_bag({'bag0'}), bag_v2)

  def test_read_bag_rejects_py_object_codec(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        BagToAdd('bag0', kd.new(a=1).get_bag(), dependencies=()),
    ])
    bag_filepath = manager._get_bag_filepath('bag0')
    payload = arolla.s11n.riegeli_dumps(
        arolla.types.PyObject(123, codec=arolla.s11n.PICKLE_PY_OBJECT_CODEC)
    )
    with open(bag_filepath, 'wb') as f:
      f.write(payload)

    global_cache_lib.get_global_cache().clear()
    reopened = DataBagManager.create_from_dir(persistence_dir)
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            '[FAILED_PRECONDITION] codec'
            " 'arolla.python.PyObjectV1Proto.extension' is not allowed"
        ),
    ):
      reopened.get_minimal_bag({'bag0'})

  def test_read_bag_rejects_non_databag_payload(self):
    persistence_dir = self.create_tempdir().full_path
    manager = DataBagManager.create_new(persistence_dir)
    manager.add_bags([
        BagToAdd('bag0', kd.new(a=1).get_bag(), dependencies=()),
    ])
    bag_filepath = manager._get_bag_filepath('bag0')
    with open(bag_filepath, 'wb') as f:
      f.write(kd.s11n.dumps(kd.slice([1, 2, 3])))

    global_cache_lib.get_global_cache().clear()
    reopened = DataBagManager.create_from_dir(persistence_dir)
    with self.assertRaisesRegex(ValueError, 'expected a DataBag'):
      reopened.get_minimal_bag({'bag0'})


if __name__ == '__main__':
  absltest.main()
