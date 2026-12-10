import csv
import os
import sys
import tempfile
import uuid
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import pandas
import pandas as pd
from botocore.exceptions import ClientError

import argument_parser_builder
import aws_interactions
import dataset_validator
import discovery_client
import message_printer as mp
import metadata_creator
import version_check
from ingest_config import aws_config, field_mapping
from time import perf_counter


def validate_arguments(args):
    input_file_path = Path(args.input)
    if not (input_file_path.exists() and input_file_path.is_file()):
        raise Exception(f"Either the input file [{input_file_path}] does not exist or it is not a valid file\n")

    output_metadata_folder = Path(args.output)
    if not (output_metadata_folder.exists() and output_metadata_folder.is_dir()):
        raise Exception(f"Either the output metadata location [{output_metadata_folder}] does not exist or it is not a valid folder\n")

def handle_error(client_error, attempt, message):
    if attempt == 3:
        mp.print_message(f"Exceeded number of attempts to recover from error; {message}")
        raise Exception(f"Unable to proceed because: \n{client_error}. \nTerminating the process.")
    else:
        mp.print_message(f"An error occurred due to: {client_error}")
        input("Fix the error and press 'Enter' to continue")
        aws_interactions.refresh_session()

def upload_files(output_file, account_number, args):
    environment = args.environment
    config = aws_config(environment)[args.source_system]
    region = aws_interactions.get_region()
    bucket = config.bucket_name
    queue_name = config.queue_name
    queue_url = f"https://sqs.{region}.amazonaws.com/{account_number}/{queue_name}"

    upload_data_set = pd.read_csv(output_file, dtype=str, keep_default_na=False)
    total = len(upload_data_set)
    grouped_data_set = upload_data_set.groupby("FileReference")
    largest_file_in_bytes = 0
    total_file_bytes_uploaded = 0
    upload_started = perf_counter()

    for counter, (_, rows) in enumerate(grouped_data_set):
        asset_id = rows.iloc[0]["UUID"]
        metadata = metadata_creator.create_metadata_for_upload(rows.iterrows())
        for attempt in range(0,4):
            upload_failed = False
            for _, row in rows.iterrows():
                file_id = row["fileId"]
                client_side_path = row["ClientSideOriginalFilepath"]
                try:
                    get_absolute_file_path = metadata_creator.get_absolute_file_path(args.input, client_side_path)
                    aws_interactions.upload_file(asset_id, bucket, file_id, get_absolute_file_path)
                    bytes_uploaded = os.path.getsize(get_absolute_file_path)
                    largest_file_in_bytes = bytes_uploaded if bytes_uploaded > largest_file_in_bytes else largest_file_in_bytes
                    total_file_bytes_uploaded += bytes_uploaded
                except ClientError as client_error:
                    message = f"terminating at file: '{file_id}' from location: '{client_side_path}'"
                    handle_error(client_error, attempt, message)
                    upload_failed = True
                    break
            if upload_failed:
                continue
            try:
                mp.print_progress("Uploading metadata")
                aws_interactions.upload_metadata(asset_id, bucket, metadata)

                mp.print_progress("Sending message to SQS")
                aws_interactions.send_sqs_message(asset_id, bucket, queue_url)
                break
            except ClientError as client_error:
                message = f"error for asset {asset_id}"
                handle_error(client_error, attempt, message)
            mp.print_progress(f"Uploaded {counter} of {total}")

    elapsed_time_secs = perf_counter() - upload_started
    minutes, seconds = divmod(elapsed_time_secs, 60)
    total_file_upload_rate_mbps = total_file_bytes_uploaded * 8 / elapsed_time_secs / 1_000_000
    total_file_megabytes_uploaded = f"{total_file_bytes_uploaded / 1_000_000:.2f} MB"
    mp.print_progress(
        f"""Uploading of files has completed; task took {int(minutes)} minutes and {seconds:.2f} seconds.
{total_file_megabytes_uploaded} of files uploaded at a rate of {total_file_upload_rate_mbps} Mbps.
Largest file was {largest_file_in_bytes / 1_000_000:.2f} MB."""
    )


def upload_files_to_ingest_bucket(data_set, args, is_upstream_valid, description_override):
    data_set: pandas.DataFrame
    output_folder = args.output
    if not is_folder_writable(output_folder):
        raise Exception (f"Unable to write to the output location: '{output_folder}', please make sure that you have necessary permissions for that folder")

    prefix = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_metadata_file = os.path.join(output_folder, f"{prefix}_proposed_ingest.csv")
    is_metadata_valid, row_count = write_intermediate_csv(args, data_set, is_upstream_valid, description_override, output_metadata_file)

    if args.dry_run:
        if is_metadata_valid:
            mp.print_message(f"Validations completed successfully. The metadata to be uploaded is saved to '{output_metadata_file}'.")
        else:
            mp.print_message("Please fix the errors identified during validation before continuing further")
            sys.exit(1)
    else:
        mp.print_message(f"The metadata to be uploaded is saved to '{output_metadata_file}'.")
        try:
            account_number = get_account_number()
            confirmation = get_confirmation_to_proceed(
                f"Uploading {row_count} records to environment: '{args.environment}', Continue? [y/n]: ")
            if confirmation:
                upload_files(output_metadata_file, account_number, args)
            else:
                sys.exit(0)
        except Exception as e:
            raise Exception(f"Error occurred during upload: \n{e}")

def write_intermediate_csv(args, data_set, is_upstream_valid, description_override, output_metadata_file):
    row_count = 0
    with open(output_metadata_file, mode="a", newline="", encoding="utf-8") as intermediate_metadata_csv:
        is_metadata_valid = is_upstream_valid
        fieldnames = metadata_creator.field_names
        writer = csv.DictWriter(intermediate_metadata_csv, fieldnames, quoting=csv.QUOTE_ALL)
        writer.writeheader()
        total = len(data_set)
        cat_ref_ids = defaultdict(lambda: str(uuid4()))
        for counter, row in data_set.iterrows():
            row_count += 1
            try:
                catalogue_ref = row[field_mapping(args.source_system).catalogue_reference_field].strip()
                metadata_uuid = cat_ref_ids[catalogue_ref]
                metadata_dict = metadata_creator.create_intermediate_metadata_dict(description_override, row, args, catalogue_ref, metadata_uuid)
                writer.writerow(metadata_dict)
                if row_count % 100 == 0:
                    intermediate_metadata_csv.flush()
                mp.print_progress(f"Writing intermediate CSV: row {counter} of {total}")
            except Exception as e:
                is_metadata_valid = False
                if args.dry_run:
                    mp.print_message(f"Error creating metadata:\n{e}")
                else:
                    raise Exception(f"Error creating metadata:\n{e}")

    return is_metadata_valid, row_count

def get_account_number():
    account_number = ""
    for attempt in range(0, 4):
        try:
            account_number = aws_interactions.get_account_number()
            break
        except ClientError as client_error:
            if attempt == 3:
                raise Exception(f"Unable to proceed because: \n{client_error}. \nTerminating the process.")
            else:
                mp.print_message(f"An error caused due to:\n{client_error}")
                input("Fix the error and press enter to continue")
                aws_interactions.refresh_session()
    return account_number

def get_confirmation_to_proceed(prompt="Are you sure?"):
    confirmation = input(prompt).strip().lower()
    return confirmation in {"y", "yes"}

def is_folder_writable(output_folder):
    try:
        testfile = tempfile.TemporaryFile(dir=output_folder)
        testfile.close()
        return True
    except (OSError, PermissionError):
        return False

def get_input_dataset(input_file_path):
    if input_file_path.suffix.lower() == ".csv":
        data_set = pd.read_csv(input_file_path, dtype=str, keep_default_na=False)
    elif input_file_path.suffix.lower() in {".xls", ".xlsx"}:
        data_set = pd.read_excel(input_file_path)
    else:
        raise Exception("Unsupported input file format. Only CSV and Excel (xls, xlsx) files are supported for input")
    return data_set

def validate_aws_connectivity():
    try:
        aws_interactions.get_account_number()
    except(ClientError, Exception) as e:
        continue_without_connectivity = input(f"Warning: Unable to connect to AWS services because:\n{e}\nDo you want to continue? y/n")
        if continue_without_connectivity.lower().strip() not in ["y", "yes"]:
            mp.print_message("Exiting")
            sys.exit(0)
        else:
            mp.print_message("Continuing without AWS connectivity")

def main():
    args = argument_parser_builder.build().parse_args()
    if not version_check.is_latest_version():
        version_check_response = input("Adhoc ingest is not at the latest version. Do you want to continue? y/n")
        if version_check_response.lower().strip() not in ["y", "yes"]:
            mp.print_message("Exiting")
            sys.exit(0)
    validate_arguments(args)
    input_file_path = Path(args.input)
    data_set = get_input_dataset(input_file_path)
    try:
        is_valid = dataset_validator.validate_dataset(data_set, str(input_file_path), args.source_system, args.dry_run)
    except Exception as e:
        raise Exception(f"Inputs supplied to the process are invalid, please fix errors before continuing: {e}")

    description_override = "description" in data_set.columns
    if not description_override:
        if not discovery_client.is_discovery_api_reachable():
            raise Exception("Discovery API is not available for getting metadata information, terminating process")
    else:
        mp.print_message("Found 'description' column in the input file, this ingest will use description supplied in the input file")

    if not args.dry_run:
        validate_aws_connectivity()

    upload_files_to_ingest_bucket(data_set, args, is_valid, description_override)

    if not args.dry_run:
        mp.print_message("Upload finished successfully")



if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        mp.print_error(e)
        sys.exit(1)
