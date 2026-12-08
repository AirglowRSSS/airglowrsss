"""Custom exceptions for the FPI data processing pipeline."""

class ProcessingError(Exception):
    """Base exception for all processing-related errors"""
    pass

class LaserProcessingError(ProcessingError):
    """Base exception for all laser-related processing errors"""
    pass

class BadLaserError(LaserProcessingError):
    """Raised when laser centerfinding fails"""
    pass

class InstrumentProcessingError(ProcessingError):
    """Base exception for general instrument processing errors"""
    pass

class BadDopplerReferenceError(ProcessingError):
    """Raised when a Doppler reference cannot be established.

    reason: machine-readable cause, one of 'no_zenith', 'no_trustworthy_zenith',
    'single_zenith' (or None).
    """
    def __init__(self, message='', reason=None):
        super().__init__(message)
        self.reason = reason

class NoSkyImagesError(ProcessingError):
    """Raised when no sky images are found for a given sky line tag"""
    pass

class NoLaserImagesError(ProcessingError):
    """Raised when no laser images are found for a given laser line tag"""
    pass
