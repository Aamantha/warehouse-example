from datetime import datetime, timedelta

def get_yesterday_date():
    """
    Returns yesterday's date (current date - 1 day).
    
    Returns:
        datetime.date: Yesterday's date
    """
    today = datetime.now().date()
    yesterday = today - timedelta(days=1)
    return yesterday

def get_current_date():
    """
    Returns the current date.
    
    Returns:
        datetime.date: Today's date
    """
    return datetime.now().date()