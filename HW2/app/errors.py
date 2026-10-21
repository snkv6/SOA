class ApiError(Exception):
    def __init__(self, status_code, error_code, message, details=None):
        self.status_code = status_code
        self.error_code = error_code
        self.message = message
        self.details = details
