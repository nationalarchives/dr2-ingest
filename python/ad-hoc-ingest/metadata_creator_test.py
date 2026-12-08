import os
import shutil
import tempfile
import textwrap
from dataclasses import replace
from io import StringIO
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import pandas as pd
import metadata_creator
from discovery_client import CollectionInfo, RecordDetails

class Test(TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.args = SimpleNamespace(
            environment="test",
            input="/home/users/input-file.csv",
            source_system="ADHOC",
        )

    def tearDown(self):
        shutil.rmtree(self.test_dir)

    def test_create_metadata_uses_uuid_for_catalogue_reference_when_provided(self):
        row = {
            "catRef": "JS 8/3",
            "description": "Description",
            "fileName": "file.pdf",
            "checksum": "checksum",
        }

        metadata = metadata_creator.create_intermediate_metadata_dict(
            True, row, self.args, {"JS 8/3": "asset-uuid"}
        )

        self.assertEqual("asset-uuid", metadata["UUID"])

    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_create_a_metadata_object_with_value_for_each_field_in_fieldnames(self, mock_former_references, mock_description):
        mock_former_references.return_value = RecordDetails("Dept Ref", "TNA Ref")
        mock_description.return_value = CollectionInfo("some_id", None, "Some description from discovery")

        field_names = metadata_creator.field_names

        csv_data = """catRef,someOtherColumn,fileName,checksum,anotherColumn
        JS 8 / 3,some_thing,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(False, row, self.args, {})
            self.assertEqual(len(field_names), len(metadata))
            self.assertTrue(all(f in metadata for f in field_names))

    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_create_a_metadata_object_from_csv_rows(self, mock_former_references, mock_description):
        mock_former_references.return_value = RecordDetails("Dept Ref", "TNA Ref")
        mock_description.return_value = CollectionInfo("some_id", None, "Some description from discovery")

        csv_data = """catRef,someOtherColumn,fileName,checksum,anotherColumn
        JS 8 / 3,some_thing,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(False, row, self.args, {})
            self.assertEqual("JS 8", metadata["Series"])
            self.assertEqual("evid0001.pdf", metadata["Filename"])
            self.assertEqual("3", metadata["FileReference"])
            self.assertEqual("9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc", metadata["checksum_sha256"])
            self.assertEqual("Some description from discovery", metadata["description"])
            self.assertEqual("d:\\js\\3\\1\\evid0001.pdf", metadata["ClientSideOriginalFilepath"])
            self.assertEqual("TNA Ref", metadata["formerRefTNA"])
            self.assertEqual("Dept Ref", metadata["formerRefDept"])
            self.assertEqual("some_id", metadata["IAID"])

    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_create_a_metadata_object_from_pa_csv_rows(
        self, mock_former_references, mock_description
    ):
        mock_former_references.return_value = RecordDetails("Dept Ref", "TNA Ref")
        mock_description.return_value = CollectionInfo(
            "some_id", None, "Some description from discovery"
        )
        csv_data = textwrap.dedent("""\
        calm_ref,catalogue_reference,file_name,checksum
        calm-123,JS8/3/2/1,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc
        """)
        data_set = pd.read_csv(StringIO(csv_data))
        pa_args = SimpleNamespace(
            environment="test",
            input="/home/users/input-file.csv",
            source_system="PA",
        )

        metadata = metadata_creator.create_intermediate_metadata_dict(
            False, data_set.iloc[0], pa_args, {}
        )

        self.assertEqual("JS8/3", metadata["Series"])
        self.assertEqual("evid0001.pdf", metadata["Filename"])
        self.assertEqual("2/1", metadata["FileReference"])
        self.assertEqual("calm-123", metadata["IAID"])
        self.assertEqual(
            "d:\\js\\3\\1\\evid0001.pdf",
            metadata["ClientSideOriginalFilepath"],
        )
        self.assertEqual(
            "9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc",
            metadata["checksum_sha256"],
        )
        self.assertEqual("Some description from discovery", metadata["description"])
        mock_description.assert_called_once_with("JS8/3/2/1")

    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_iaid_should_come_from_discovery_if_iaid_is_not_set(
            self, mock_former_references, mock_description
    ):
        mock_former_references.return_value = RecordDetails("Dept Ref", "TNA Ref")
        mock_description.return_value = CollectionInfo(
            "some_id", None, "Some description from discovery"
        )

        pa_args = SimpleNamespace(
            environment="test",
            input="/home/users/input-file.csv",
            source_system="PA",
        )
        row = {"calm_ref": "", "catalogue_reference": "JS8/3/2/1", "file_name": "evid0001.pdf", "checksum": "9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"}

        metadata = metadata_creator.create_intermediate_metadata_dict(
            False, row, pa_args, {}
        )
        self.assertEqual("some_id", metadata["IAID"])


    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_create_a_metadata_object_with_title_from_discovery_containing_comma(self,
                                                                                                     mock_former_references,
                                                                                                     mock_collection_info):
        mock_former_references.return_value = RecordDetails("Dept Ref", "TNA Ref")
        mock_collection_info.return_value = CollectionInfo("some_id", None, "Some information about Kew, Richmond, London")

        csv_data = """catRef,someOtherColumn,fileName,checksum,anotherColumn
        JS 8/3,some_thing,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(False, row, self.args, {})
            self.assertEqual("JS 8", metadata["Series"])
            self.assertEqual("evid0001.pdf", metadata["Filename"])
            self.assertEqual("3", metadata["FileReference"])
            self.assertEqual("9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc", metadata["checksum_sha256"])
            self.assertEqual("Some information about Kew, Richmond, London", metadata["description"])
            self.assertEqual("d:\\js\\3\\1\\evid0001.pdf", metadata["ClientSideOriginalFilepath"])
            self.assertEqual("TNA Ref", metadata["formerRefTNA"])
            self.assertEqual("Dept Ref", metadata["formerRefDept"])
            self.assertEqual("some_id", metadata["IAID"])

    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_create_a_filename_from_various_paths_independent_of_platform(self, mock_former_references, mock_collection_info):
        mock_former_references.return_value = RecordDetails("dept_ref", "tna_ref")
        mock_collection_info.return_value = CollectionInfo("some_id", None, "Some description from discovery")

        csv_data = """catRef,fileName,checksum
        JS 8/3,d:\\js\\3\\1\\evid0001.pdf,windows_absolute_path
        JS 8/4,c:\\evid0001.pdf,windows_absolute_path_at_root
        JS 8/5,c:\old_folder\evid0001.pdf,windows_absolute_path_single_slash
        JS 8/6,/home/users/evid0001.pdf,unix_absolute_path
        JS 8/7,c:evid0001.pdf,windows_no_slashes
        JS 8/7,\\a\\b\\evid0001.pdf,windows_relative_single_slash
        JS 8/8,c:/abcd/evid0001.pdf,windows_absolute_path_forward_slash"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(False, row, self.args, {})
            self.assertEqual("evid0001.pdf", metadata["Filename"])

    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_use_title_as_description_when_title_is_available_from_discovery(self, mock_former_references, mock_collection_info):
        mock_former_references.return_value = RecordDetails("A", "B")
        mock_collection_info.return_value = CollectionInfo("some_id", "Some title", "Some description from discovery")

        csv_data = """catRef,someOtherColumn,fileName,checksum,anotherColumn
            JS 8/3,some_thing,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(False, row, self.args, {})
            self.assertEqual("Some title", metadata["description"])


    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_not_create_dept_ref_when_it_does_not_exist(self, mock_former_references, mock_collection_info):
        mock_former_references.return_value = RecordDetails(None, "TNA Ref")
        mock_collection_info.return_value = CollectionInfo("some_id", "Some title", "Some description from discovery")

        csv_data = """catRef,someOtherColumn,fileName,checksum,anotherColumn
            JS 8/3,some_thing,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(False, row, self.args, {})
            self.assertEqual("TNA Ref", metadata["formerRefTNA"])
            self.assertEqual("", metadata["formerRefDept"])


    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_create_an_md5_hash_if_checksum_is_missing_from_the_input(self, mock_former_references, mock_collection_info):
        mock_former_references.return_value = RecordDetails(None, "TNA Ref")
        mock_collection_info.return_value = CollectionInfo("some_id", "Some title", "Some description from discovery")

        tmp1 = os.path.join(self.test_dir, "ad_hoc_ingest_test_file1.txt")
        with open(tmp1, "w") as f:
            f.write("temporary file one")

        csv_data = f"""catRef,someOtherColumn,fileName,checksum,anotherColumn
        JS 8/3,duplicate_value_allowed_here,{tmp1},,another"""
        data_set = pd.read_csv(StringIO(csv_data), dtype={"checksum": str}, keep_default_na=False)
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(False, row, self.args, {})
            self.assertEqual("3a16291a00172e7af139cef48d1fe2f7", metadata["checksum_md5"])

    @patch("discovery_client.get_title_and_description")
    @patch("discovery_client.get_former_references")
    def test_create_metadata_should_throw_exception_when_it_cannot_find_title_or_description_from_discovery(self, mock_former_ref, mock_description):
        mock_former_ref.return_value = RecordDetails("A", "B")
        mock_description.return_value = CollectionInfo("some_id", "", "")

        csv_data = f"""catRef,someOtherColumn,fileName,checksum,anotherColumn
            someTestCatRef,some_thing,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        first_row = data_set.iloc[0]

        with self.assertRaises(Exception) as e:
            metadata_creator.create_intermediate_metadata_dict(False, first_row, self.args, {})

        self.assertEqual("Title and Description both are empty for 'someTestCatRef', unable to proceed with this record", str(e.exception))

    @patch("discovery_client.get_title_and_description")
    def test_create_metadata_should_use_description_from_the_input_csv_when_it_is_available(self, mock_title_and_description):
        csv_data = textwrap.dedent("""\
        catRef,description,fileName,checksum
        "E 31/2/1, f 14r","An amazing description","file:/Y:/Great%20Domesday/E31-2-1/E31-2-1_0147.tif","2a368731b73500c509dddb231bd178e98e7f0f95ad6d8045068dcd9e85646104"
        """)
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(True, row, self.args, {})
            mock_title_and_description.assert_not_called()
            self.assertEqual("E 31", metadata["Series"])
            self.assertEqual("E31-2-1_0147.tif", metadata["Filename"])
            self.assertEqual("2/1, f 14r", metadata["FileReference"])
            self.assertEqual("2a368731b73500c509dddb231bd178e98e7f0f95ad6d8045068dcd9e85646104",
                             metadata["checksum_sha256"])
            self.assertEqual("An amazing description", metadata["description"])
            self.assertEqual("file:/Y:/Great%20Domesday/E31-2-1/E31-2-1_0147.tif", metadata["ClientSideOriginalFilepath"])
            self.assertEqual("", metadata["formerRefTNA"])
            self.assertEqual("", metadata["formerRefDept"])
            self.assertEqual("", metadata["IAID"])
            self.assertEqual("Born Digital", metadata["digitalAssetSource"])

    @patch("discovery_client.get_title_and_description")
    def test_create_metadata_should_use_digital_asset_source_as_passed_in_arguments(self, mock_title_and_description):
        csv_data = """catRef,description,fileName,checksum
            "",An amazing description,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(True, row,
                                                                          SimpleNamespace(environment="test",
                                                                                          input="/home/users/input-file.csv",
                                                                                          asset_source="Surrogate",
                                                                                          source_system="ADHOC"), {})
            mock_title_and_description.assert_not_called()
            self.assertEqual("Surrogate", metadata["digitalAssetSource"])

    @patch("discovery_client.get_title_and_description")
    def test_create_metadata_should_default_to_born_digital_when_no_argument_used_for_asset_source(self, mock_title_and_description):
        csv_data = """catRef,description,fileName,checksum
            "",An amazing description,d:\\js\\3\\1\\evid0001.pdf,9584816fad8b38a8057a4bb90d5998b8679e6f7652bbdc71fc6a9d07f73624fc"""
        data_set = pd.read_csv(StringIO(csv_data))
        for index, row in data_set.iterrows():
            metadata = metadata_creator.create_intermediate_metadata_dict(True, row, self.args, {})
            mock_title_and_description.assert_not_called()
            self.assertEqual("Born Digital", metadata["digitalAssetSource"])


    def test_create_upload_metadata_should_create_correct_metadata_based_on_the_intermediate_metadata_row(self):
        intermediate_metadata = textwrap.dedent("""\
        "Series","UUID","fileId","description","Filename","FileReference","ClientSideOriginalFilepath","formerRefDept","formerRefTNA","checksum_md5","checksum_sha256","IAID","digitalAssetSource"
        "S 31","9631b877-6f17-48b6-a59b-6241cb62a908","9d4bb6a7-7198-47c3-9240-e34bef43a911","This is 10 half of the book with a dummy catalog reference","10_half.png","2/1, f 0v","pages/10_half.png","FR-DEPT","FR-TNA","","4a3b2311c781f19b4642baeae66503ac57b0d0d9ce0b91694b588f7ae269675d","SOME_IAID","Surrogate"
        """)
        data_set = pd.read_csv(StringIO(intermediate_metadata))
        metadata = metadata_creator.create_metadata_for_upload(data_set.iterrows())

        self.assertEqual(1, len(metadata))
        self.assertEqual("S 31", metadata[0]["Series"])
        self.assertEqual("9631b877-6f17-48b6-a59b-6241cb62a908", metadata[0]["UUID"])
        self.assertEqual("9d4bb6a7-7198-47c3-9240-e34bef43a911", metadata[0]["fileId"])
        self.assertEqual("This is 10 half of the book with a dummy catalog reference", metadata[0]["description"])
        self.assertEqual("10_half.png", metadata[0]["Filename"])
        self.assertEqual("2/1, f 0v", metadata[0]["FileReference"])
        self.assertEqual("pages/10_half.png", metadata[0]["ClientSideOriginalFilepath"])
        self.assertEqual("FR-DEPT", metadata[0]["formerRefDept"])
        self.assertEqual("FR-TNA", metadata[0]["formerRefTNA"])
        self.assertEqual("4a3b2311c781f19b4642baeae66503ac57b0d0d9ce0b91694b588f7ae269675d", metadata[0]["checksum_sha256"])
        self.assertEqual("SOME_IAID", metadata[0]["IAID"])
        self.assertEqual("Surrogate", metadata[0]["digitalAssetSource"])

    def test_create_upload_metadata_should_not_add_iaid_to_upload_metadata_if_it_is_empty(self):
        intermediate_metadata = textwrap.dedent("""\
        "Series","UUID","fileId","description","Filename","FileReference","ClientSideOriginalFilepath","formerRefDept","formerRefTNA","checksum_md5","checksum_sha256","IAID","digitalAssetSource"
        "S 31","9631b877-6f17-48b6-a59b-6241cb62a908","9d4bb6a7-7198-47c3-9240-e34bef43a911","This is 10 half of the book with a dummy catalog reference","10_half.png","2/1, f 0v","pages/10_half.png","FR-DEPT","FR-TNA","","4a3b2311c781f19b4642baeae66503ac57b0d0d9ce0b91694b588f7ae269675d","","Surrogate"
        """)
        data_set = pd.read_csv(StringIO(intermediate_metadata), keep_default_na=False)
        metadata = metadata_creator.create_metadata_for_upload(data_set.iterrows())

        self.assertNotIn("IAID", metadata[0])
