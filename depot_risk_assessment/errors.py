class DepotRiskError(Exception):
    """A problem the user can fix (bad input, missing config, failed download); shown without a traceback."""
