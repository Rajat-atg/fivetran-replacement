import re
from datetime import datetime, timezone


class DQRules:
    """
    Production-ready Data Quality Rules for streaming event validation.

    Categories Covered:
    1. Structure / Schema
    2. Null & Completeness
    3. Value Validation
    4. Date & Time

    Design Principles:
    - All methods return boolean (True = pass, False = fail)
    - Fail-safe: no exceptions propagated
    - Lightweight for streaming use
    """

    EMAIL_PATTERN = re.compile(r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$')
    PHONE_PATTERN = re.compile(r'^\+?[1-9]\d{9,14}$')

    TYPE_MAP = {
        "int": int,
        "float": (int, float),
        "string": str,
        "bool": bool
    }


    # Internal helper functionalities


    @staticmethod
    def _get_param(params, key, default=None):
        """
        Safely retrieve a parameter from params dict.

        Args:
            params (dict): Rule configuration
            key (str): Parameter key
            default: Default value if key not present

        Returns:
            Any: Parameter value or default
        """
        if not params:
            return default
        return params.get(key, default)

    # 1. STRUCTURE / SCHEMA CHECKS

    @staticmethod
    def required_field(payload, params):
        """
        Validate that a required field exists in payload.

        Args:
            payload (dict): Event data
            params (dict): {"field": "<column_name>"}

        Returns:
            bool: True if field exists, else False
        """
        field = DQRules._get_param(params, "field")
        return bool(field and field in payload)

    @staticmethod
    def field_type(payload, params):
        """
        Validate that a field has the expected data type.

        Args:
            payload (dict): Event data
            params (dict): {
                "field": "<column_name>",
                "type": "int|float|string|bool"
            }

        Returns:
            bool: True if type matches, else False
        """
        field = DQRules._get_param(params, "field")
        expected_type = DQRules._get_param(params, "type")

        if not field or field not in payload:
            return False

        if expected_type not in DQRules.TYPE_MAP:
            return False

        value = payload.get(field)
        return isinstance(value, DQRules.TYPE_MAP[expected_type])

    @staticmethod
    def no_extra_fields(payload, params):
        """
        Validate that payload does not contain unexpected fields.

        Args:
            payload (dict): Event data
            params (dict): {"allowed_fields": [list of valid fields]}

        Returns:
            bool: True if no extra fields exist, else False
        """
        allowed = set(DQRules._get_param(params, "allowed_fields", []))
        return set(payload.keys()).issubset(allowed)


    # 2. NULL & COMPLETENESS CHECKS


    @staticmethod
    def not_null(value, params=None):
        """
        Validate that value is not None.

        Args:
            value: Field value
            params (dict, optional): Not used

        Returns:
            bool: True if value is not None, else False
        """
        return value is not None

    @staticmethod
    def not_empty(value, params=None):
        """
        Validate that a string value is not empty or whitespace.

        Args:
            value: Field value
            params (dict, optional): Not used

        Returns:
            bool: True if non-empty string, else False
        """
        if value is None:
            return False
        return str(value).strip() != ""


    # =========================================================
    # 3. VALUE VALIDATION
    # =========================================================

    @staticmethod
    def range_check(value, params):
        """
        Validate numeric value within a range.

        Args:
            value: Numeric value
            params (dict): {
                "min": minimum value (optional),
                "max": maximum value (optional)
            }

        Returns:
            bool: True if within range, else False
        """
        if value is None:
            return False

        min_val = DQRules._get_param(params, "min")
        max_val = DQRules._get_param(params, "max")

        try:
            if min_val is not None and value < min_val:
                return False
            if max_val is not None and value > max_val:
                return False
            return True
        except TypeError:
            return False

    @staticmethod
    def enum_check(value, params):
        """
        Validate that value belongs to an allowed set.

        Args:
            value: Field value
            params (dict): {"allowed": [list of allowed values]}

        Returns:
            bool: True if value is allowed, else False
        """
        allowed = DQRules._get_param(params, "allowed", [])
        return value in allowed

    @staticmethod
    def regex_check(value, params):
        """
        Validate value against a regex pattern.

        Args:
            value: Field value
            params (dict): {"pattern": "<regex>"}

        Returns:
            bool: True if pattern matches, else False
        """
        if value is None:
            return False

        pattern = DQRules._get_param(params, "pattern")
        if not pattern:
            return False

        try:
            return re.match(pattern, str(value)) is not None
        except re.error:
            return False

    @staticmethod
    def email_check(value, params=None):
        """
        Validate email format using standard pattern.

        Args:
            value: Email string
            params (dict, optional): Not used

        Returns:
            bool: True if valid email, else False
        """
        if value is None:
            return False
        return DQRules.EMAIL_PATTERN.match(str(value)) is not None

    @staticmethod
    def phone_check(value, params=None):
        """
        Validate phone number format (international).

        Args:
            value: Phone number string
            params (dict, optional): Not used

        Returns:
            bool: True if valid phone number, else False
        """
        if value is None:
            return False
        return DQRules.PHONE_PATTERN.match(str(value)) is not None

    @staticmethod
    def min_length(value, params):
        """
        Validate minimum string length.

        Args:
            value: Field value
            params (dict): {"min_length": int}

        Returns:
            bool: True if length >= min_length, else False
        """
        if value is None:
            return False

        min_len = DQRules._get_param(params, "min_length", 0)
        return len(str(value)) >= min_len

    @staticmethod
    def max_length(value, params):
        """
        Validate maximum string length.

        Args:
            value: Field value
            params (dict): {"max_length": int}

        Returns:
            bool: True if length <= max_length, else False
        """
        if value is None:
            return False

        max_len = DQRules._get_param(params, "max_length", float("inf"))
        return len(str(value)) <= max_len

    @staticmethod
    def age_check(value, params):
        """
        Validate age within acceptable range.

        Args:
            value: Age (int)
            params (dict): {
                "min_age": int,
                "max_age": int
            }

        Returns:
            bool: True if valid age, else False
        """
        if value is None:
            return False

        min_age = DQRules._get_param(params, "min_age", 0)
        max_age = DQRules._get_param(params, "max_age", 120)

        return min_age <= value <= max_age

    # 4. DATE & TIME CHECKS


    @staticmethod
    def timestamp_format(value, params):
        """
        Validate timestamp format.

        Args:
            value: Timestamp string
            params (dict): {"format": "<datetime_format>"}

        Returns:
            bool: True if format is valid, else False
        """
        if value is None:
            return False

        fmt = DQRules._get_param(params, "format")
        if not fmt:
            return False

        try:
            datetime.strptime(value, fmt)
            return True
        except Exception:
            return False

    @staticmethod
    def not_future_date(value, params=None):
        """
        Validate that timestamp is not in the future.

        Args:
            value: ISO datetime string
            params (dict, optional): Not used

        Returns:
            bool: True if not future, else False
        """
        if value is None:
            return False

        try:
            dt = datetime.fromisoformat(value)
            # FIX 4a: datetime.fromisoformat() returns a timezone-aware datetime
            # when the ISO string contains a UTC offset (e.g. "2024-01-01T10:00:00+05:30").
            # The old code compared this against datetime.utcnow() which is timezone-naive,
            # raising TypeError: "can't compare offset-naive and offset-aware datetimes".
            # Normalise by stripping tzinfo so the comparison is always naive-vs-naive
            # (both treated as UTC wall-clock time, which is consistent with utcnow()).
            if dt.tzinfo is not None:
                dt = dt.replace(tzinfo=None)
            return dt <= datetime.utcnow()
        except Exception:
            return False

    @staticmethod
    def max_age_of_event(value, params):
        """
        Validate that event is not older than allowed threshold.

        Args:
            value: ISO datetime string
            params (dict): {"max_delay_seconds": int}

        Returns:
            bool: True if event is within allowed delay, else False
        """
        if value is None:
            return False

        max_delay = DQRules._get_param(params, "max_delay_seconds", float("inf"))

        try:
            event_time = datetime.fromisoformat(value)
            # FIX 4b: Same timezone mismatch as not_future_date — strip tzinfo
            # before comparing with the naive datetime.utcnow() value so the
            # subtraction does not raise TypeError on tz-aware timestamp strings.
            if event_time.tzinfo is not None:
                event_time = event_time.replace(tzinfo=None)
            delay = (datetime.utcnow() - event_time).total_seconds()
            return delay <= max_delay
        except Exception:
            return False
