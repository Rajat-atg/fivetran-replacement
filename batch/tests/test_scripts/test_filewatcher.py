from shutil import copyfile
from utilities import utils
import logging
import pytest
import hashlib
import os
from mock import patch, MagicMock

config = utils.get_config_parser()
logging.getLogger().setLevel(logging.INFO)


def create_file(file_uri,file_row,no_lines):
        #first 2 arguments compulsory third is optional
        number_lines = no_lines
        print("calling create_file_function" + file_uri + file_row + no_lines.__str__())
        i = 1
        try:
            open_name = '%s.open' % __name__
            with patch(open_name, create=True) as mock_open:
                mock_open.return_value = MagicMock(spec="file_name")

            with open(file_uri, 'w') as f:
                while i <= number_lines:
                    i = i + 1  # update counter
                    f.write(str(i) + '|' + file_row + '\n')
        except StopIteration as ex:
            print(ex)
            pytest.fail("failed")

def create_empty_file(file_uri):
    if not (os.path.isfile(file_uri)):
        os.system('touch {}'.format(file_uri))


#def test_observer():

def test_on_created():
        print("This is test")
        input = config.get('Directory', 'inbound')
        output = config.get('Directory', 'outbound')
        file_name = "hd_abc.txt"
        create_file(input + file_name, "something", 10)
        actual_file = input + file_name
        output_file = output + file_name

        logging.info(f'intbound: {actual_file} outbound : {output_file}')


        try:
            copyfile(actual_file, output_file)

        except Exception as ex:
            print(ex)
            #error.Errors(ex).errorrun()
            pytest.fail("failed")
            copyfile(actual_file, config.get('Directory', 'error') + file_name)

        def file_as_bytes(file):
            with file:
                return file.read()

        f3 = hashlib.sha256(file_as_bytes(open(actual_file, 'rb'))).hexdigest()
        f2 = hashlib.sha256(file_as_bytes(open(output_file, 'rb'))).hexdigest()

        assert f3 == f2

if __name__ == '__main__':

    test_on_created()