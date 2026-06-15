import cx_Oracle
from .errorhandlingscript import Errors
from .logger import LogFramework


class BaseDBConnection:
    """
    Base database constructor object for RDBMS.
    """
    # Database name
    db_engine = 'unknown'

    def __init__(self, settings_dict, logger=None):
        # Database connection
        self.connection = None
        # Database cursor
        self.cursor = None
        # A dictionary containing credentials for connecting database,
        # such as HOST, PORT, USER, PASSWORD, etc.
        self.setting_dict = settings_dict

        # Create a new logger if not exist, otherwise use the passed logger
        if not logger:
            logger = LogFramework(__name__).get_logger()
        self.logger = logger

    def connect(self):
        """
        Create connection to database and set cursor.
        """
        if self.connection is None:
            try:
                # Get connection parameters
                conn_params = self._get_connection_params()
                # Establish the connection
                self.connection = self._get_new_connection(conn_params)
            except Exception as e:
                Errors(e).errorrun()
                raise
            # try:
            #     raise NoRolesException
            # except NoRolesException as e:
            #     Errors(e).errorrun()
            #     raise

        # Created cursor if the database connection succeeded
        self.cursor = self._create_cursor()
        self.logger.info("Successfully connected to {0} database".format(self.db_engine))

    def _get_connection_params(self):
        """
        Return a dict of parameters suitable for get_new_connection from setting_dict.
        Dictionary keys may vary depend on different types of RDBMS.
        """
        raise NotImplementedError('subclasses of BaseDBConnection may require a get_connection_params() method')

    def _get_new_connection(self, conn_params):
        """
        Create a new connection to the database.
        """
        raise NotImplementedError('subclasses of BaseDBConnection may require a get_new_connection() method')

    def _create_cursor(self):
        """
        Return a cursor after the connection is established.
        """
        raise NotImplementedError('subclasses of BaseDBConnection may require a create_cursor() method')

    def disconnect(self):
        """
        Disconnect from database.
        """
        if self.connection:
            try:
                self.commit()
                self._close()
            except Exception as e:
                Errors(e).errorrun()
                raise
        self.connection = None
        self.cursor = None
        self.logger.info("Successfully disconnected from {0} database".format(self.db_engine))

    def _close(self):
        """
        Close the connection to database.
        """
        if self.connection:
            self.connection.close()
            self.cursor.close()

    def execute(self, sql, params=None, commit=True):
        """
        Execute SQL statement.
        :param sql: sql statement
        :param params: parameters, can be a dictionary or sequence or as keyword parameters.
        :param commit: boolean, specify if commit or not after execution
        """
        raise NotImplementedError('subclasses of BaseDBConnection may require a execute() method')

    def batch_execute(self, sql, params=None, commit=True):
        """
        Batch statement execution.
        Execute the same statement repeatedly for a large set of data.
        """
        pass

    def commit(self):
        """
        Commit a transaction.
        :return:
        """
        if self.connection is not None:
            return self.connection.commit()

    def rollback(self):
        """
        Rollback a transaction.
        """
        pass

    def fetch(self):
        """
        Returns all rows of a query result.
        """
        pass

    def insert(self):
        pass

    def update(self):
        pass

    def delete(self):
        pass





class OracleDB(BaseDBConnection):
    """
    Oracle database connection and operation.
    Usage:
        db = OracleDB(settings_dict, logger)
        db.connect()
        db.execute(sql_query, commit=True)
        db.disconnect()
    """
    db_engine = 'Oracle'


    def _get_connection_params(self):
        """
        Collect database connection credentials from setting_dict.
        """
        kwargs = {}
        kwargs['HOST'] = self.setting_dict.get('HOST')
        kwargs['PORT'] = self.setting_dict.get('PORT')
        kwargs['USER'] =  self.setting_dict.get('USER')
        kwargs['NAME'] = self.setting_dict.get('NAME')
        kwargs['PASSWORD'] = self.setting_dict.get('PASSWORD')
        return kwargs

    def _make_dsn(self):
        """
        Return a string suitable for use as the dsn parameter for connect().
        """
        return cx_Oracle.makedsn(host=self.setting_dict['HOST'],
                                 port=int(self.setting_dict['PORT']),
                                 service_name=self.setting_dict['NAME'])

    def _get_new_connection(self, conn_params):
        """
        Return a connection obj of Oracle DB.
        """
        return cx_Oracle.connect(
            user=conn_params['USER'],
            password=conn_params['PASSWORD'],
            dsn=self._make_dsn(),
        )

    def _create_cursor(self):
        return self.connection.cursor()

    def execute(self, sql, params=None, commit=False):
        """
        Execute SQL statements such as query, insert, update or delete.
        :param sql: sql statement
        :param params: parameters, can be a dictionary or sequence or as keyword parameters.
        :param commit: boolean, specify if commit or not after execution
        """
        try:
            if params:
                self.cursor.execute(sql, params)
            else:
                self.cursor.execute(sql)

            if commit:
                self.connection.commit()

        except Exception as e:
            Errors(e).errorrun()

    def fetch(self):
        """
        Returns all rows of a query result.
        """
        try:
            result = self.cursor.fetchall()
        except Exception as e:
            Errors(e).errorrun()
            raise
        return result

