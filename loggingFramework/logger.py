import configparser
import logging
from logging.handlers import TimedRotatingFileHandler, SMTPHandler
import os.path
import traceback
import io
import sys
import socket
from inspect import currentframe

# Read log configuration file
__location__ = os.path.realpath(os.path.join(os.getcwd(), os.path.dirname(__file__)))
config = configparser.ConfigParser()
config.read((os.path.join(__location__, 'log.conf')))

log_file_name = config.get('Logging', 'log_file_name')
log_backup_count = config.getint('Logging', 'log_backup_count')  # Number of log files to be stored in database
log_max_byte = config.getint('Logging', 'log_max_byte')  # Maximum file size upto which a logfile can store data.
log_when = config.get('Logging', 'log_when')  # At what time the log file need to be changed
console_msg_format = config.get('Logging', 'console_msg_format')
file_msg_format = config.get('Logging', 'file_msg_format')
date_format = config.get('Logging', 'date_format')


# _wrapper_srcfile is used when walking the stack to check when we've got the first
# caller stack frame, by skipping frames whose filename is that of this
# module's source. It therefore should contain the filename of this module's
# source file.
# loggingFramework._srcfile is the filename of the python build in loggingFramework module

_wrapper_srcfile = None
if __file__.lower()[-4:] in ['.pyc', '.pyo']:
    _wrapper_srcfile = __file__.lower()[:-4] + '.py'
else:
    _wrapper_srcfile = __file__
_wrapper_srcfile = os.path.normcase(_wrapper_srcfile)


class CustomFormatter(logging.Formatter):
    def format(self, record):
        """
        Format the specified record as text.
        Add trace information to the output message.
        """

        record.message = record.getMessage()
        if self.usesTime():
            record.asctime = self.formatTime(record, self.datefmt)
        s = self.formatMessage(record)
        if record.trace_info:
            s += '\nTrace callers: ' + record.trace_info
        if record.exc_info:
            # Cache the traceback text to avoid converting it multiple times
            # (it's constant anyway)
            if not record.exc_text:
                record.exc_text = self.formatException(record.exc_info)
        if record.exc_text:
            if s[-1:] != "\n":
                s = s + "\n"
            s = s + record.exc_text
        if record.stack_info:
            if s[-1:] != "\n":
                s = s + "\n"
            s = s + self.formatStack(record.stack_info)
        return s


class CustomLogRecord(logging.LogRecord):
    """
    A LogRecord instance represents an event being logged.
    Add "trace_info".
    """
    def __init__(self, name, level, pathname, lineno,
                 msg, args, exc_info, trace_info, func=None, sinfo=None, **kwargs):
        super().__init__(name, level, pathname, lineno,
                 msg, args, exc_info, func=func, sinfo=sinfo, **kwargs)
        self.trace_info = trace_info


class CustomLogger(logging.Logger):
    """
    Custom logger for Python build-in loggingFramework module.

    Extend the log methods by adding a boolean argument "trace".
    If trace=True, the trace information (all caller's names) will be displayed in the log message.

    "trace_info" format:
        - function callers are separated by "::"
        - for each function caller part, it has two parts, caller name and line number, which are separated by ":"
            <caller_1:line_no_1>::<caller_2:line_no_2>::<caller_3:line_no_3>
        - caller name has three parts separated by "."
            module_name.class_name.function_or_method_name
        - note that class_name or function_or_method_name can be empty if the caller is not in a class or not in a function

        e.g. "Trace callers: example.first_cls.second_func():9::example.first_func():5::example:11"
    """

    def debug(self, msg, *args, trace=False, **kwargs):
        """
        Log 'msg % args' with severity 'DEBUG'.
        e.g.
            logger.debug("Houston, we have a %s", "thorny problem", trace=True, exc_info=1)
        """
        if self.isEnabledFor(logging.DEBUG):
            self._log(logging.DEBUG, msg, args, trace=trace, **kwargs)

    def info(self, msg, *args, trace=False, **kwargs):
        """
        Log 'msg % args' with severity 'INFO'.
        e.g.
            logger.info("Houston, we have a %s", "interesting problem", trace=True, exc_info=1)
        """
        if self.isEnabledFor(logging.INFO):
            self._log(logging.INFO, msg, args, trace=trace, **kwargs)

    def warning(self, msg, *args, trace=False, **kwargs):
        """
        Log 'msg % args' with severity 'WARNING'.
        e.g.
            logger.warning("Houston, we have a %s", "bit of a problem", trace=True, exc_info=1)
        """
        if self.isEnabledFor(logging.WARNING):
            self._log(logging.WARNING, msg, args, trace=trace, **kwargs)

    def error(self, msg, *args, trace=True, **kwargs):
        """
        Log 'msg % args' with severity 'ERROR'. Trace information will be added.
        e.g.
            logger.error("Houston, we have a %s", "major problem", trace=True, exc_info=1)
        """
        if self.isEnabledFor(logging.ERROR):
            self._log(logging.ERROR, msg, args, trace=trace, **kwargs)

    def exception(self, msg, *args, trace=True, exc_info=True, **kwargs):
        """
        Convenience method for loggingFramework an ERROR with exception information.
        Trace information will be added.
        e.g.
            logger.exception("Houston, we have a %s")
        """
        self.error(msg, *args, trace=trace, exc_info=exc_info, **kwargs)

    def _log(self, level, msg, args, trace=False, exc_info=None, extra=None, stack_info=False):
        """
        Low-level loggingFramework routine which creates a LogRecord and then calls
        all the handlers of this logger to handle the record.
        """
        sinfo = None
        trace_info = None
        if logging._srcfile or _wrapper_srcfile:
            # IronPython doesn't track Python frames, so findCaller raises an
            # exception on some versions of IronPython. We trap it here so that
            # IronPython can use loggingFramework.
            try:
                fn, lno, func, sinfo = self.findCaller(stack_info)
                if trace:
                    trace_info = self.find_all_callers()
            except ValueError: # pragma: no cover
                fn, lno, func = "(unknown file)", 0, "(unknown function)"
        else:  # pragma: no cover
            fn, lno, func = "(unknown file)", 0, "(unknown function)"
        if exc_info:
            if isinstance(exc_info, BaseException):
                exc_info = (type(exc_info), exc_info, exc_info.__traceback__)
            elif not isinstance(exc_info, tuple):
                exc_info = sys.exc_info()
        record = self.makeRecord(self.name, level, fn, lno, msg, args,
                                 exc_info, trace_info, func, extra, sinfo)
        self.handle(record)

    def makeRecord(self, name, level, fn, lno, msg, args, exc_info, trace_info,
                   func=None, extra=None, sinfo=None):
        """
        A factory method which can be overridden in subclasses to create
        specialized LogRecords.
        """
        rv = CustomLogRecord(name, level, fn, lno, msg, args, exc_info, trace_info, func,
                             sinfo)
        if extra is not None:
            for key in extra:
                if (key in ["message", "asctime"]) or (key in rv.__dict__):
                    raise KeyError("Attempt to overwrite %r in LogRecord" % key)
                rv.__dict__[key] = extra[key]
        return rv

    def findCaller(self, stack_info=False):
        """
        Find the stack frame of the caller so that we can note the source
        file name, line number and function name.
        """
        f = currentframe()
        # On some versions of IronPython, currentframe() returns None if
        # IronPython isn't run with -X:Frames.
        if f is not None:
            f = f.f_back
        rv = "(unknown file)", 0, "(unknown function)", None
        while hasattr(f, "f_code"):
            co = f.f_code
            filename = os.path.normcase(co.co_filename)
            if filename == logging._srcfile or filename == _wrapper_srcfile:
                f = f.f_back
                continue
            sinfo = None
            if stack_info:
                sio = io.StringIO()
                sio.write('Stack (most recent call last):\n')
                traceback.print_stack(f, file=sio)
                sinfo = sio.getvalue()
                if sinfo[-1] == '\n':
                    sinfo = sinfo[:-1]
                sio.close()
            rv = (co.co_filename, f.f_lineno, co.co_name, sinfo)
            break
        return rv

    def find_all_callers(self):
        """
        Get all the caller info.
        :param stack_info: if show stack info in the log
        :return: (fn, lno, func, sinfo)
        """
        # Get the current frame
        f = currentframe()

        if f is not None:
            f = f.f_back

        caller_list = []

        while hasattr(f, "f_code"):
            co = f.f_code
            file_name = co.co_filename
            _filename = os.path.normcase(file_name)
            # Skip the frame in current module
            if _filename == logging._srcfile or _filename == _wrapper_srcfile:
                f = f.f_back
                continue
            # If the frame is not in current module

            line_no = f.f_lineno
            module_name, _ = os.path.splitext(os.path.basename(file_name))
            function_name = co.co_name

            # If the caller is not in a function/method
            if function_name == '<module>':
                caller_name = module_name
            # If the caller is in a function/method
            else:
                # If the caller is in a method of a function
                if 'self' in f.f_locals:
                    # Get class name and attach method name
                    class_name = f.f_locals['self'].__class__.__name__
                    caller_name = module_name + '.' + class_name + '.' + function_name + '()'
                # If the caller is in a function
                else:
                    caller_name = module_name + '.' + function_name + '()'


            caller = caller_name + ':' + str(line_no)
            caller_list.append(caller)

            f = f.f_back

        callers = '::'.join(caller_list)
        return callers


class HostnameFilter(logging.Filter):
    hostname = socket.gethostname()

    def filter(self, record):
        record.hostname = HostnameFilter.hostname
        return True


class LogFramework:
    """
    Customized log framework.

    Usage:
        from loggers import LogFramework
        logger = LogFramework("logger_name").get_logger()

        logger.info("Write down log message here.")


    ******* Example *******

        /example.py
            from loggers import LogFramework
            logger = LogFramework("exampleLogger").get_logger()

            def first_func():
                first_cls().second_func()

            class first_cls:
                def second_func(self):
                    logger.info("msg from second func", trace=True)

            first_func()

        Log output:
        2019-07-16 15:15:51 EDT-0400 | exampleLogger | second_func:9 | INFO | msg from second func!
        Trace callers: example.first_cls.second_func():9::example.first_func():5::example:11

    ***********************
    """
    logging_level = logging.DEBUG

    def __init__(self,
                 logger_name=None,
                 log_file_name=log_file_name,
                 log_backup_count=log_backup_count,
                 log_max_byte=log_max_byte,
                 log_when=log_when,
                 console_msg_format=console_msg_format,
                 file_msg_format=file_msg_format,
                 date_format=date_format):
        """
        :param logger_name: logger name
        :param log_file_name: log file path
        :param log_backup_count: backup count for TimedRotatingFileHandler
        :param log_max_byte: log size limit for TimedRotatingFileHandler
        :param log_when: loggingFramework frequency for TimedRotatingFileHandler
        :param console_msg_format: console log format
        :param file_msg_format: file log format
        :param date_format: datetime format
        """

        self.log_file_name = log_file_name
        self.log_backup_count = log_backup_count
        self.log_max_byte = log_max_byte
        self.log_when = log_when
        self.console_msg_format = console_msg_format
        self.file_msg_format = file_msg_format
        self.date_format = date_format
        # Use the custom logger
        logging.setLoggerClass(CustomLogger)
        if logger_name:
            # Create a custom logger
            self.logger = logging.getLogger(logger_name)
        else:
            self.logger = logging.getLogger(__name__)
        # Set logger level
        self.logger.setLevel(self.logging_level)
        # Add hostname to logs
        self.logger.addFilter(HostnameFilter())

        # Set log level of Handlers
        self.console_handler_level = "DEBUG"  # default is DEBUG
        self.file_handler_level = "DEBUG"  # default is DEBUG
        self.email_handler_level = "ERROR"  # default is ERROR

        # Email setup
        self.mail_server = 'smtp.ameritas.com'
        self.mail_port = 25
        self.mail_from_email = "alm_support@ameritas.com"
        self.mail_to_email = 'gunjan.dhawas@ameritas.com'
        self.subject = 'Re: Error Notification from ALM Data Extraction'

        # Get server names
        self.dev_server = 'ohcirhdl1d.ameritas.com'
        self.prod_server = 'nelirhdl1p.ameritas.com'

    def _add_console_handler(self):
        """
        Create a console handler.
        """
        # Below code writes the log messages to console and setting up the level to INFO to all level except debug
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.DEBUG)
        # Create formatter for console handler
        console_formatter = CustomFormatter(self.console_msg_format,
                                              datefmt=self.date_format)
        # Add formatter to handler
        console_handler.setFormatter(console_formatter)
        # Add handler to logger
        self.logger.addHandler(console_handler)

    def _add_file_handler(self):
        """
        Create a file handler.
        """
        # Below steps write the log messages to file and setting up the level to INFO to store all levels of loggingFramework
        # Changes log file on the basis of time and appending timestamp to backup file
        file_handler = TimedRotatingFileHandler(self.log_file_name,
                                                when=self.log_when,
                                                backupCount=self.log_backup_count)
        file_handler.setLevel(logging.DEBUG)
        # Create formatter for file handler
        file_formatter    = CustomFormatter(self.file_msg_format, datefmt=self.date_format)
        # Add formatter to handler
        file_handler.setFormatter(file_formatter)
        # Add handler to logger
        self.logger.addHandler(file_handler)

    def _add_SMTP_handler(self):
        """
        Generate email notification for error logs.
        """
        # Add server type to the subject line
        hostname = socket.gethostname()
        if hostname == self.dev_server:
            server_name = "DEV"
        elif hostname == self.prod_server:
            server_name = "PROD"
        else:
            server_name = "TEST"
        full_subject = self.subject + " - " + server_name

        email_handler = SMTPHandler(mailhost=(self.mail_server, self.mail_port),
                                    fromaddr=self.mail_from_email,
                                    toaddrs=self.mail_to_email,
                                    subject=full_subject,
                                    credentials=(None, None),
                                    secure=())
        # Set log level for email handler
        numeric_level = logging.getLevelName(self.email_handler_level)
        email_handler.setLevel(numeric_level)
        # Create formatter for email handler
        email_formatter = CustomFormatter(self.file_msg_format, datefmt=self.date_format)
        # Add formatter to handler
        email_handler.setFormatter(email_formatter)
        # Add handler to logger
        self.logger.addHandler(email_handler)

    def get_logger(self):
        """
        Create a logger with console and file handlers.
        :return: logger
        """
        self._add_console_handler()
        self._add_file_handler()
        # If mail_server has been set up, add SMTP handler
        if self.mail_server is not None:
            self._add_SMTP_handler()

        return self.logger

