from loggingFramework.logger import LogFramework
import pandas as pd
from os import path
from loggingFramework.errorhandlingscript import Errors


logging = LogFramework("validate_excel").get_logger()


class ValidateExcel:

    def validate_excel(self, file_path, excel_df):
        is_valid = True
        excel_name = path.basename(file_path).split('.')[0].split('/')[-1]

        xls = pd.ExcelFile(file_path)
        sheets = xls.sheet_names

        total_sheets = excel_df.shape[0]
        try:
            if total_sheets == len(sheets):
                message = "Number of sheets matched"
                logging.info(message)
                for sheet in sheets:
                    df = pd.read_excel(xls, sheet)
                    excel_sheet = excel_df.loc[excel_df['SHEET_NAME'] == sheet]
                    excel_sheet_col = excel_sheet.iloc[0]['COLUMN_NAMES']
                    if list(excel_sheet_col.split(",")) == list(df.columns.values):
                        message = f"Columns matched for {sheet} in {excel_name}"
                        logging.info(message)
                    else:
                        message = f"Columns did not match for {sheet} in {excel_name} " \
                            f"or header is not present at 1st row"
                        is_valid = False
                        logging.error(message)
                        return message, is_valid
            else:
                message = "Number of sheets did not match"
                is_valid = False
                logging.error(message)
                return message, is_valid
            return message, is_valid
        except Exception as ex:
            message = Errors(ex, logger=logging).errorrun()
            is_valid = False
            return message, is_valid


if __name__ == '__main__':
    excel = ValidateExcel()
    print(excel.validate_excel(r"D:\Work Documents\yeild\yield.xlsx"))
