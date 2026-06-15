from utilities import utils
import logging
import pytest
from cx_Oracle import Connection
from mock import patch, MagicMock
from tests.fixtures.test_rdbms_fixture import get_delete_query,get_create_query,read_line

config = utils.get_config_parser()
logging.getLogger().setLevel(logging.INFO)



@pytest.fixture(scope='module')
def file_watcher():
    """
    Establishing connection to oracle DB and doing setup
    :param : NA
    :return: Connection details and Cursor
    """
    connection: Connection = utils.get_oracle_connection_obj()
    cur = connection.cursor()
    file_uri = config.get('Directory', 'inbound')
    file_name = config.get('Files', 'file_watcher_file')
    number_of_lines = 10
    actual_name = file_uri + file_name

    i = 1
    try:
        open_name = '%s.open' % __name__
        with patch(open_name, create=True) as mock_open:
            mock_open.return_value = MagicMock(spec="file_name")

        with open(actual_name, 'w') as f:
            while i <= number_of_lines:
                i = i + 1  # update counter
                f.write(str(i) + '|' + file_name + '\n')
    except StopIteration as ex:
        print(ex)
        pytest.fail("failed")

    yield cur
    cur.close()
    connection.close()
