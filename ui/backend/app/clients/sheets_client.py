"""
Google Sheets API client for discovering sheets, columns, and reading data.

This client authenticates using the Cloud Run service account (no explicit
credentials file needed). It's used by the backend to discover sheet metadata
without calling the Cloud Function.
"""

from typing import Optional, List, Dict, Any
import logging
from google.auth.transport.requests import Request
from googleapiclient.discovery import build
import google.auth
from googleapiclient.errors import HttpError  
from batch.schema_evolution import normalize_column_name

logger = logging.getLogger(__name__)


class SheetsClient:
    """Wrapper around Google Sheets API v4."""

    def __init__(self):
        """Initialize Sheets client with auto-detected credentials."""
        self.credentials, self.project_id = google.auth.default(
            scopes=[
                'https://www.googleapis.com/auth/spreadsheets.readonly',
                'https://www.googleapis.com/auth/drive.readonly',
            ]
        )
        self.service = build('sheets', 'v4', credentials=self.credentials)
        logger.info(f"SheetsClient initialized with project_id={self.project_id}")

    
    def _get_actual_row_count(self, spreadsheet_id: str, sheet_name: str) -> int:
        try:
            response = self.service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range=f"{sheet_name}!A1:Z",  # Read all rows
            majorDimension='ROWS',
        ).execute()
        
            rows = response.get('values', [])
            return len(rows)
        except Exception:
            logger.exception(f"Failed to get actual row count for {sheet_name}")
            return 0

    def discover_sheets(self, spreadsheet_id: str) -> Dict[str, Any]:
        """
        Discover all sheets (tabs) in a spreadsheet.

        Args:
            spreadsheet_id: Google Sheets ID (raw ID or full URL)

        Returns:
            {
                "spreadsheet_id": "...",
                "sheets": [
                    {"sheet_name": "Sheet1", "sheet_id": 0, "row_count": 1000, ...},
                    {"sheet_name": "Sheet2", "sheet_id": 123, "row_count": 500, ...},
                ],
                "named_ranges": [
                    {"name": "sales_data", "range": "Sheet1!A1:Z100"},
                ],
            }
        """
        try:
            response = self.service.spreadsheets().get(
                spreadsheetId=spreadsheet_id,
                fields='spreadsheetId,properties,sheets,namedRanges',
            ).execute()

            sheets = []
            for sheet in response.get('sheets', []):
                props = sheet.get('properties', {})
                sheet_id = props.get('sheetId', -1)

                actual_rows = self._get_actual_row_count(spreadsheet_id, props.get('title', ''))


                sheets.append({
                    'sheet_name': props.get('title', 'Unknown'),
                    'sheet_id': props.get('sheetId', -1),
                    'row_count': actual_rows,
                    'column_count': props.get('gridProperties', {}).get('columnCount', 0),
                })

            named_ranges = [
                {
                    'name': nr.get('name'),
                    'range': nr.get('range', {}).get('sheetId'),
                    'a1_notation': _range_to_a1(nr.get('range', {})),
                }
                for nr in response.get('namedRanges', [])
            ]

            return {
                'spreadsheet_id': response.get('spreadsheetId'),
                'sheets': sheets,
                'named_ranges': named_ranges,
            }
        except Exception as exc:
            logger.exception(f"Failed to discover sheets for {spreadsheet_id}: {exc}")
            raise


    def get_columns(
        self,
        spreadsheet_id: str,
        sheet_name: str,
        header_row_offset: Optional[int] = None,
        cell_range: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Discover columns in a sheet with optional header row auto-detection.

        Args:
            spreadsheet_id: Google Sheets ID
            sheet_name: Sheet tab name (e.g., "Sheet1")
            header_row_offset: Row number of header (0-indexed). If -1, auto-detect.
            cell_range: Cell range to scan (e.g., "A1:Z100"). If None, scan first 50 rows.

        Returns:
            {
                "header_row_offset": 0,
                "header_row_detected": True,
                "header_row_confidence": 0.95,
                "columns": [
                    {"bq_column": "order_id", "suggested_bq_type": "INT64", "source_name": "Order ID"},
                    {"bq_column": "customer_email", "suggested_bq_type": "STRING", "source_name": "Customer Email"},
                ],
            }
        """
        try:
            # Determine cell range
            if not cell_range:
                cell_range = f"{sheet_name}!A1:Z50"  # Scan first 50 rows

            # Fetch raw data
            response = self.service.spreadsheets().values().get(
                spreadsheetId=spreadsheet_id,
                range=cell_range,
                majorDimension='ROWS',
            ).execute()

            rows = response.get('values', [])
            if not rows:
                return {
                    'header_row_offset': 0,
                    'header_row_detected': False,
                    'header_row_confidence': 0.0,
                    'columns': [],
                }

            # Auto-detect header row if needed
            if header_row_offset == -1 or header_row_offset is None:
                header_row_offset, confidence = _detect_header_row(rows)
            else:
                confidence = 1.0

            # Extract columns from header row
            if header_row_offset >= len(rows):
                return {
                    'header_row_offset': header_row_offset,
                    'header_row_detected': False,
                    'header_row_confidence': 0.0,
                    'columns': [],
                }

            header_row = rows[header_row_offset]
            columns = []

            for idx, header_name in enumerate(header_row):
                if not header_name or not header_name.strip():
                    continue

                bq_col_name = normalize_column_name(header_name)
                bq_type = _infer_bq_type(rows, header_row_offset + 1, idx)

                columns.append({
                    'bq_column': bq_col_name,
                    'suggested_bq_type': bq_type,
                    'source_name': header_name,
                    'column_index': idx,
                })

            return {
                'header_row_offset': header_row_offset,
                'header_row_detected': confidence > 0.5,
                'header_row_confidence': confidence,
                'columns': columns,
            }
        except Exception as exc:
            logger.exception(f"Failed to get columns for {spreadsheet_id}!{sheet_name}: {exc}")
            raise

    def read_data(
        self,
        spreadsheet_id: str,
        sheet_name: str,
        cell_range: str,
    ) -> List[Dict[str, Any]]:
        """
        Read raw data from a sheet as list of dicts.

        Args:
            spreadsheet_id: Google Sheets ID
            sheet_name: Sheet tab name
            cell_range: Cell range (e.g., "A1:Z1000")

        Returns:
            List of row dicts
        """
        try:
            response = self.service.spreadsheets().values().get(
                spreadsheetId=spreadsheet_id,
                range=f"{sheet_name}!{cell_range}",
                majorDimension='ROWS',
            ).execute()

            rows = response.get('values', [])
            return rows
        except Exception as exc:
            logger.exception(f"Failed to read data from {spreadsheet_id}!{sheet_name}: {exc}")
            raise

    def grant_permissions_to_service_accounts(
        self,
        spreadsheet_id: str,
        service_account_emails: List[str],
    ) -> Dict[str, Any]:
        """
        Auto-grant Viewer permission to service accounts on a Sheets document.
        
        Args:
            spreadsheet_id: Google Sheets ID
            service_account_emails: List of SA emails to share with
        
        Returns:
            {"status": "success", "permissions_granted": [...]}
        """
        try:
            # Build Google Drive service for sharing (Sheets are stored on Drive)
            drive_service = build('drive', 'v3', credentials=self.credentials)
            
            granted = []
            errors = []
            
            for sa_email in service_account_emails:
                try:
                    # Grant Viewer access (role='reader')
                    permission = {
                        'type': 'user',
                        'role': 'reader',  # Viewer permission
                        'emailAddress': sa_email,
                    }
                    
                    drive_service.permissions().create(
                        fileId=spreadsheet_id,
                        body=permission,
                        fields='id',
                    ).execute()
                    
                    granted.append(sa_email)
                    logger.info(f"Granted Viewer to {sa_email} on sheet {spreadsheet_id}")
                    
                except HttpError as e:
                    error_msg = f"Failed to grant to {sa_email}: {str(e)}"
                    errors.append(error_msg)
                    logger.warning(error_msg)
                    # Continue trying other SAs even if one fails
            
            return {
                "status": "success" if granted else "failed",
                "permissions_granted": granted,
                "errors": errors,
                "spreadsheet_id": spreadsheet_id,
            }
        
        except Exception as exc:
            logger.exception(f"Failed to grant permissions: {exc}")
            return {
                "status": "failed",
                "permissions_granted": [],
                "errors": [str(exc)],
                "spreadsheet_id": spreadsheet_id,
            }

    def revoke_permissions_from_service_accounts(
        self,
        spreadsheet_id: str,
        service_account_emails: List[str],
    ) -> Dict[str, Any]:
        """
        Remove Viewer permission from service accounts on a Sheets document.
        
        Used when:
        - User deletes a connection
        - User explicitly clicks "Revoke Access"
        - Compliance/audit requirement
        
        Args:
            spreadsheet_id: Google Sheets ID
            service_account_emails: List of SA emails to revoke
        
        Returns:
            {
                "status": "success",
                "permissions_revoked": [...],
                "spreadsheet_id": "..."
            }
        """
        try:
            drive_service = build('drive', 'v3', credentials=self.credentials)
            
            # First, list all permissions to find SA entries
            try:
                perms_response = drive_service.permissions().list(
                    fileId=spreadsheet_id,
                    fields='permissions(id,emailAddress,role)',
                ).execute()
            except HttpError as e:
                logger.warning(f"Failed to list permissions: {e}")
                return {
                    "status": "failed",
                    "permissions_revoked": [],
                    "errors": [str(e)],
                    "spreadsheet_id": spreadsheet_id,
                }
            
            revoked = []
            errors = []
            
            for perm in perms_response.get('permissions', []):
                email = perm.get('emailAddress', '')
                perm_id = perm.get('id')
                
                # Check if this permission belongs to one of our SAs
                if email in service_account_emails:
                    try:
                        # Delete the permission
                        drive_service.permissions().delete(
                            fileId=spreadsheet_id,
                            permissionId=perm_id,
                        ).execute()
                        
                        revoked.append(email)
                        logger.info(f"Revoked {email} from {spreadsheet_id}")
                        
                    except HttpError as e:
                        error_msg = f"Failed to revoke {email}: {str(e)}"
                        errors.append(error_msg)
                        logger.warning(error_msg)
            
            status = "success" if revoked else "not_found"
            
            return {
                "status": status,
                "permissions_revoked": revoked,
                "errors": errors,
                "spreadsheet_id": spreadsheet_id,
            }
        
        except Exception as exc:
            logger.exception(f"Failed to revoke permissions: {exc}")
            return {
                "status": "failed",
                "permissions_revoked": [],
                "errors": [str(exc)],
                "spreadsheet_id": spreadsheet_id,
            }


# ─────────────────────────────────────────────────────────────────────────
# Helper functions
# ─────────────────────────────────────────────────────────────────────────

def _infer_bq_type(rows: List[List[str]], start_row: int, col_idx: int) -> str:
    """
    Infer BigQuery data type from column values.
    
    Simple heuristic: check first 10 non-empty values.
    """
    import re
    
    values = []
    for row_idx in range(start_row, min(start_row + 10, len(rows))):
        if col_idx < len(rows[row_idx]):
            val = rows[row_idx][col_idx]
            if val and isinstance(val, str) and val.strip():
                values.append(val.strip())
    
    if not values:
        return 'STRING'
    
    # Check if all are integers
    if all(re.match(r'^-?\d+$', v) for v in values):
        return 'INT64'
    
    # Check if all are floats
    if all(re.match(r'^-?\d+\.?\d*$', v) for v in values):
        return 'FLOAT64'
    
    # Check if all are ISO dates
    if all(re.match(r'^\d{4}-\d{2}-\d{2}', v) for v in values):
        return 'DATE'
    
    # Check if all are ISO datetimes
    if all(re.match(r'^\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}:\d{2}', v) for v in values):
        return 'TIMESTAMP'
    
    # Default to STRING
    return 'STRING'



def _detect_header_row(rows: List[List[str]]) -> tuple:
        """
        Auto-detect which row is the header.
        
        Returns: (header_row_index, confidence_score)
        """
        if not rows:
            return 0, 0.0
        
        scores = []
        
        for row_idx, row in enumerate(rows[:20]):  # Check first 20 rows
            if not row:
                continue
            
            score = 0.0
            text_cols = 0
            non_empty_cols = 0
            
            for cell in row:
                if not cell or not isinstance(cell, str):
                    continue
                
                non_empty_cols += 1
                cell_str = cell.strip()
                
                # Prefer text over numbers
                if not cell_str.replace('.', '').replace('-', '').replace('+', '').isdigit():
                    text_cols += 1
            
            if non_empty_cols > 0:
                # Text ratio: 0.7-1.0 is good for headers
                text_ratio = text_cols / non_empty_cols
                score += min(text_ratio, 1.0) * 0.5
                
                # Column density: more columns = better
                score += min(non_empty_cols / 10, 1.0) * 0.3
                
                # Prefer row 0 (most common case)
                if row_idx == 0:
                    score *= 1.2  # Boost row 0, not penalize
                else:
                    score *= 0.9  # Slight penalty for other rows
            
            scores.append((row_idx, score))
        
        if not scores:
            return 0, 0.0
        
        best_row, best_score = max(scores, key=lambda x: x[1])
        return best_row, min(best_score, 1.0)
    

def _range_to_a1(range_obj: Dict[str, Any]) -> str:
    sheet_id = range_obj.get('sheetId', 0)
    start_row = range_obj.get('startRowIndex', 0)
    end_row = range_obj.get('endRowIndex', 1)
    start_col = range_obj.get('startColumnIndex', 0)
    end_col = range_obj.get('endColumnIndex', 1)
    start_a1 = f"{chr(65 + start_col % 26)}{start_row + 1}"
    end_a1 = f"{chr(65 + (end_col - 1) % 26)}{end_row}"
    return f"{start_a1}:{end_a1}"
