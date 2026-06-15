# ##################################################################################################################
# ##---------------------------------- ERROR HANDLING FRAMEWORK ----------------------------------------------###
# ###############################################################################################################
# ## Error handling framework is designed to automate the process in such a way that whenever an exception    ###
# ## occur, it will search for the exception class in error_codes.json (which is maintained by the user) and  ###
# ## if it matches, then specific message defined in error_codes.json will be printed out, along with system  ###
# ## message. Otherwise, only system message will be printed out.                                             ###
# ##                                                                                                          ###
# ## This framework can also handle user defined exception, which can be defined under base class ErrorCode.  ###
# ##                                                                                                          ###
# ## The class Errors() takes input as the result of an exception i.e. e (Exception as e).                    ###
# ##                                                                                                          ###
################################################################################################################
import sys
import traceback
import json
from .logger import LogFramework
import os


"""
Changes:
1. pass logger to error handling
2. add loggingFramework info for errors
3. code improvement:
    - merge Errors and Errorfunc classes
    - improve the logic when handling different types of errors
        - how to determine the error type
"""


# --------------------------------------------------------------------------------------------------------------#
# ErrorCode() - Base class for exceptions in this module.
# --------------------------------------------------------------------------------------------------------------#
class ErrorCode(Exception):
    pass


# --------------------------------------------------------------------------------------------------------------#
# Whenever a new user defined exception is need to be created, custom class should be defined or added in below
# part, with ErrorCode() as parent class for it.
# Also, new exception class along with detailed description should be added in maintained JSON file - error_codes.json
# --------------------------------------------------------------------------------------------------------------#
class NoRolesException(ErrorCode):
    pass


# --------------------------------------------------------------------------------------------------------------#
# Errors() - Class contains below functions:
# 1. Opens the JSON file which maintains the error message and exceptions.
# 2. Error function to process string type message.
# 3. Error function to process messages of custom type.
# 4. Error function to process json type messages.
# 5. Functions that define at which particular place the error occurs.
# --------------------------------------------------------------------------------------------------------------#
#####################################################################################################################
# ## The result of an exception is either in a JSON format(which is comes from an API call) or in a string format. ###
# ## Below function checks the format of the error and also checks whether that particular error is documented in  ###
# ## error JSON(defined by user). If the error is present, then it takes the message from the error Json and prints###
# ## it along with the system message. If not, then it just prints the error message out from the system.          ###
# ####################################################################################################################
class Errors(ErrorCode):

    # with open('/home/dataiku/dss/uploads/AMERITAS/datasets/json2/json2.txt') as f:
    __location__ = os.path.realpath(os.path.join(os.getcwd(), os.path.dirname(__file__)))
    with open((os.path.join(__location__, 'error_codes.json'))) as f:
        error_json = json.load(f)

    def __init__(self, msg, logger=None):
        self.msg = msg
        self.excep_type = msg.__class__.__name__
        self.module_name = msg.__class__.__module__
        if not logger:
            logger = LogFramework(__name__).get_logger()
        self.logger = logger

    # -----------------------------------------------------------------------------------------------------------------#
    # Function for processing and printing string type messages.
    # -----------------------------------------------------------------------------------------------------------------#
    def builtin_err_func(self):
        err_msg = ""
        for error_id, error_info in self.error_json.items():
            if self.excep_type == error_info['ErrorType']:
                user_error_message = error_info['UserDesc']
                err_msg = "Error Type     : {0} \nError Code     : {1}  \nUser message   : {2} \nSystem message : {3}" \
                    .format(self.excep_type, error_id, user_error_message, self.msg)
                break
        if not err_msg:
            err_msg = 'Error type     :{}'.format(self.excep_type) + '\n' + 'Error message  :{}'.format(self.msg)

        return err_msg

    # -----------------------------------------------------------------------------------------------------------------#
    # Function for processing and printing custom type messages.
    # -----------------------------------------------------------------------------------------------------------------#
    def custom_err_func(self):
        err_msg = ""
        for error_id, error_info in self.error_json.items():
            if self.excep_type == error_info['ErrorType']:
                user_error_message = error_info['UserDesc']
                err_msg = "Error Type     : {0} \nError Code     : {1} \nUser message   : {2}" \
                    .format(self.excep_type, error_id, user_error_message)
                break
        if not err_msg:
            err_msg = 'Custom message is not available'

        return err_msg

    # -----------------------------------------------------------------------------------------------------------------#
    # Function for processing and printing json type messages.
    # -----------------------------------------------------------------------------------------------------------------#
    def json_err_func(self):
        err_msg = ""
        json_err = self.msg.response['Error']
        for error_id, error_info in self.error_json.items():
            if json_err['Code'] == error_info['ErrorType']:
                error_code = json_err['Code']
                sys_error_message = json_err['Message']
                resource_name = json_err['Resource']
                user_error_message = error_info['UserDesc']
                err_msg = "Error Type     :   {0} \nUser message   : {1} \nSystem message : {2} \nResource name  :{3}" \
                    .format(error_code, user_error_message, sys_error_message, resource_name)
                break
        if not err_msg:
            err_msg = 'Error type   :{}'.format(json_err['Code']) + '\n' + 'Error message:{}'.format(
                json_err['Message'])
        return err_msg

    # ##---------------------------------------------------------------------------------------------------------------###
    # ## Traceback is used to get the information related to the line no., name of the file, line definition and module
    # ## name where the error occured.
    # ##---------------------------------------------------------------------------------------------------------------###
    def err_tb(self):
        ex_type, ex_value, ex_traceback = sys.exc_info()
        trace_back = traceback.extract_tb(ex_traceback)
        tb_f = trace_back[0]
        trace_info = "In file {0}, on line {1} at statement {2} below error occurred" \
            .format(tb_f[0], tb_f[1], tb_f[3])
        return trace_info


    def errorrun(self):
        """
        Checks need to be performed to determine whether an exception is user defined or built in.
        Once confirmed, then check for the type of error message JSON or string.
        Accordingly need to call the below functions:
            ### json_err_func : for json type error
            ### str_err_func : for built-in error
            ### custom_err_func : for user defined exception
        """
        template = "An exception of type {0} occurred.".format(self.excep_type)
        traceback_info = self.err_tb()

        # ## Check for exception result type :
        # If the error obj is a user defined error in this module
        if hasattr(sys.modules[__name__], self.excep_type):
            err_info = self.custom_err_func()
        # If the error message is json
        elif isinstance(self.msg, dict):
            err_info = self.json_err_func()
        # If the error is built-in error
        else:
            err_info = self.builtin_err_func()

        # Pass the error info to logger
        self.logger.exception(template + '\n' + traceback_info + '\n' + err_info)
        return template + '--' + traceback_info + '--' + err_info
