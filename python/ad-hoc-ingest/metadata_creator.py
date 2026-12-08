import hashlib
import os
import uuid
from pathlib import Path, PureWindowsPath, PurePosixPath

import discovery_client
from ingest_config import field_mapping

def create_intermediate_metadata_dict(description_override, row, args, cat_ref_ids):
    source_system = args.source_system
    catalogue_ref = row[field_mapping(source_system).catalogue_reference_field].strip()
    metadata_uuid = cat_ref_ids.get(catalogue_ref, str(uuid.uuid4()))
    file_path = row[field_mapping(source_system).file_name_field].strip()
    if not description_override:
        collection_info = discovery_client.get_title_and_description(catalogue_ref)
        discovery_iaid = collection_info.iaid
        former_references = discovery_client.get_former_references(collection_info.iaid)
        former_ref_dept = former_references.formerRefDept
        former_ref_tna = former_references.formerRefTNA

        if not collection_info.title and not collection_info.description:
            raise Exception(f"Title and Description both are empty for '{catalogue_ref}', unable to proceed with this record")

        description_to_use = collection_info.title if collection_info.title is not None else collection_info.description
    else:
        former_ref_dept = ""
        former_ref_tna = ""
        description_to_use = row["description"].strip()
        discovery_iaid = ""
    series_end_index = 2 if source_system == "PA" else 1
    series = "/".join(catalogue_ref.split("/")[0:series_end_index]).strip()
    iaid = row["calm_ref"] if row.get("calm_ref", "").strip() != "" else discovery_iaid
    metadata = {"Series": series, "UUID": metadata_uuid, "fileId": str(uuid.uuid4()),
                "description": description_to_use, "Filename": get_filename_from_cross_platform_path(file_path),
                "FileReference": catalogue_ref.removeprefix(series).strip().removeprefix("/").strip(),
                "ClientSideOriginalFilepath": file_path, "IAID": iaid,
                "formerRefDept": "" if former_ref_dept is None else former_ref_dept,
                "formerRefTNA": "" if former_ref_tna is None else former_ref_tna}

    asset_source = getattr(args, "asset_source", None)
    if asset_source:
        metadata["digitalAssetSource"] = args.asset_source
    else:
        metadata["digitalAssetSource"] = "Born Digital"

    sha256_checksum = row["checksum"].strip()
    if not sha256_checksum:
        metadata["checksum_md5"] = create_md5_hash(get_absolute_file_path(args.input, file_path))
        metadata["checksum_sha256"] = ""
    else:
        metadata["checksum_md5"] = ""
        metadata["checksum_sha256"] = sha256_checksum

    return metadata

def create_metadata_for_upload(rows):
    all_metadata = []
    for _, row in rows:
        metadata = {
            "Series": row["Series"],
            "UUID": row["UUID"],
            "fileId": row["fileId"],
            "description": row["description"],
            "Filename": row["Filename"],
            "FileReference": row["FileReference"],
            "ClientSideOriginalFilepath": row["ClientSideOriginalFilepath"],
        }
        if row["IAID"] != "":
            metadata["IAID"] = row["IAID"]
        if row["digitalAssetSource"] != "":
            metadata["digitalAssetSource"] = row["digitalAssetSource"]
        if row["formerRefDept"] != "":
            metadata["formerRefDept"] = row["formerRefDept"]
        if row["formerRefTNA"] != "":
            metadata["formerRefTNA"] = row["formerRefTNA"]
        if row["checksum_sha256"] == "":
            metadata["checksum_md5"] = row["checksum_md5"]
        else:
            metadata["checksum_sha256"] = row["checksum_sha256"]
        all_metadata.append(metadata)
    return all_metadata

field_names = ["Series", "UUID", "fileId", "description", "Filename", "FileReference",
                  "ClientSideOriginalFilepath", "formerRefDept", "formerRefTNA", "checksum_md5", "checksum_sha256", "IAID", "digitalAssetSource"]

def get_absolute_file_path(input_path, relative_or_absolute_file_path):
    input_file_path = Path(input_path).resolve()

    if Path(relative_or_absolute_file_path).is_absolute():
        return str(relative_or_absolute_file_path)
    else:
        normalised_relative_path = os.path.normpath(relative_or_absolute_file_path.replace("\\", "/"))
        full_path = Path(input_file_path.parent / normalised_relative_path).resolve()
        return str(full_path)

def create_md5_hash(file_path, chunk_size=8192):
    md5 = hashlib.md5()
    with open(file_path, "rb") as the_file:   # open in binary mode
        for chunk in iter(lambda: the_file.read(chunk_size), b""):
            md5.update(chunk)
    return md5.hexdigest()

def get_filename_from_cross_platform_path(path_str):
    if "\\" in path_str or ":" in path_str: #maybe Windows path
        return PureWindowsPath(path_str).name.strip()
    else :
        return PurePosixPath(path_str).name.strip()

