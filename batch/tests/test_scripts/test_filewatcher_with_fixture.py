import sys
sys.path.append('../../')
from utilities import utils
import logging
import os
import pytest
from time import sleep
import hashlib
from tests.fixtures.filewatcher_fixture import file_watcher

import pathlib

config = utils.get_config_parser()
logging.getLogger().setLevel(logging.INFO)

def test_on_created(file_watcher):
    print("This is test")
    input = config.get('Directory', 'inbound')
    output = config.get('Directory', 'outbound')
    file_name = config.get('Files', 'file_watcher_file')
    actual_file = input + file_name
    output_file = output + file_name

    logging.info(f'intbound: {actual_file} outbound : {output_file}')

    def file_as_bytes(file):
        with file:
            return file.read()

    def open_file(output_file, attempts=1, timeout=5, sleep_int=500):
        f1 = None
        f2 = None
        if attempts < timeout and os.path.exists(output_file) and os.path.isfile(output_file):
            try:
                f1 = hashlib.sha256(file_as_bytes(open(actual_file, 'rb'))).hexdigest()
                f2 = hashlib.sha256(file_as_bytes(open(output_file, 'rb'))).hexdigest()
            except:
                # perform an action
                sleep(sleep_int)
                open_file(output_file, attempts + 1)

        assert f1 == f2
