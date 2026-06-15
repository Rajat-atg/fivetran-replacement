#!/usr/bin/python
# #################################################################################################################### #
#              FILE NAME  - MAIN.PY                                                                                    #
#              PURPOSE    - ENTRY POINT FOR FRAMEWORK                                                                  #
#              CREATED BY - SIRIUS SOLUTIONS PVT LTD                                                                   #
#              CREATED ON - 14 JUNE 2019                                                                               #
# #################################################################################################################### #
import sys
import os
sys.path.append(os.path.dirname(os.path.realpath(__file__))+'/../../../')
from batch.src.extraction.rdbms_extraction import ExtractSource
from batch.utilities.aes_cipher import AESCipher
from loggingFramework.logger import LogFramework
from batch.utilities.utils import Util
import argparse


logging = LogFramework("main").get_logger()

parser = argparse.ArgumentParser(description='Extracts data from source system and create delimited files')
parser.add_argument('extraction_id', metavar='extraction_id', type=int, nargs='+',
                    help='Corresponding extraction_id from extraction_details table for which data needs '
                         'to be extracted')
parser.add_argument('-min_value', metavar='min_value', type=str,
                    help='Value from which data needs to be extracted, if not passed framework will extract data '
                         'from the value present in source table for incremental column')
parser.add_argument('-max_value', metavar='max_value', type=str,
                    help='Value to which data needs to be extracted, if not passed framework will extract data '
                         'till max date present in source table')
parser.add_argument('-encrypt_file', metavar='encrypt_file', type=str,
                    help='Encrypts the file and stores it in same location with same file name and .enc extension')

args = parser.parse_args()

logging.info("########################################## MAIN.PY #####################################################")

if __name__ == '__main__':
    extraction_id = args.extraction_id[0]
    utils = Util()
    extract_source = ExtractSource()
    json = utils.get_json_config_details()
    input_key_file = json["encryption"]["key"]
    with open(input_key_file, 'r') as file:
        input_key = file.read()
    enc = AESCipher(input_key)
    if args.encrypt_file:
        logging.info(f'Encrypting {args.encrypt_file} file')
        enc.encrypt_file(args.encrypt_file)
        logging.info('File encrypted successfully')
        logging.info(f"Encrypted file is {args.encrypt_file.split('.')[0]}.enc")

    if extraction_id != 0:
        logging.info(f"Calling extract_source_data() with extraction_id = {extraction_id}")
        extract_source.extract_source_data(extraction_id, args.min_value, args.max_value, enc)


