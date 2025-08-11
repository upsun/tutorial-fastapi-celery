import os
import logging
from dotenv import load_dotenv

load_dotenv()

# Setup logging for config
logger = logging.getLogger(__name__)

# Ensure database directory exists (with error handling for read-only filesystems)
def ensure_db_directory():
    """Ensure the database directory exists"""
    db_path = os.getenv("FLOWER_DB_URL", "sqlite:///app/db/flower.db")
    if db_path.startswith("sqlite:///"):
        db_file = db_path.replace("sqlite:///", "")
        db_dir = os.path.dirname(db_file)
        if db_dir and not os.path.exists(db_dir):
            try:
                os.makedirs(db_dir, exist_ok=True)
                logger.info(f"Created database directory: {db_dir}")
            except (OSError, PermissionError) as e:
                logger.warning(f"Could not create database directory {db_dir}: {e}")
                # For local development, fall back to current directory
                if db_dir == "/app/db":
                    return "sqlite:///flower.db"
    return db_path

# Initialize database directory
db_url = ensure_db_directory()

# Flower configuration
broker = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0")
backend = os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/0")

# Basic authentication (optional) - Flower expects a list for this one
basic_auth = os.getenv("FLOWER_BASIC_AUTH", "admin:admin").split(",")

# Server configuration
port = int(os.getenv("PORT", 5555))
address = "0.0.0.0"

# Enable auto-refresh
auto_refresh = True
refresh_interval = 30000  # 30 seconds

# Task columns to display (comma-separated string for Flower)
tasks_columns = 'name,uuid,state,args,kwargs,result,received,started,timestamp,runtime,worker,exchange,routing_key,retries,revoked'

# Worker columns to display (comma-separated string for Flower)
worker_columns = 'name,status,active,processed,load_avg,pool,pool_size'

# URL prefix (useful for reverse proxy setups)
url_prefix = os.getenv("FLOWER_URL_PREFIX", "")

# Persistent mode
persistent = True

# Database URL for persistent mode (use mounted storage path on Upsun)
db = db_url

# Maximum number of tasks to keep in memory
max_tasks = 10000

# Enable/disable task purging
purge_offline_workers = 300  # Purge offline workers after 5 minutes

# Logging configuration
logging = 'INFO'

# Custom task formatters
def format_task(task):
    """Custom task formatting for display"""
    if task.name:
        # Simplify task names for display
        task_name = task.name.split('.')[-1]  # Get last part of task name
        return task_name
    return task.uuid[:8]  # Show first 8 chars of UUID if no name

# Task runtime formatting
def format_time(timestamp):
    """Format timestamp for display"""
    if timestamp:
        return timestamp.strftime('%Y-%m-%d %H:%M:%S')
    return 'N/A'

# Custom CSS (optional)
custom_css = """
.navbar-brand {
    font-weight: bold;
    color: #2c3e50 !important;
}

.table-hover tbody tr:hover {
    background-color: #f8f9fa;
}

.badge {
    font-size: 0.8em;
    padding: 0.3em 0.6em;
}

.task-success {
    background-color: #d4edda;
    border-color: #c3e6cb;
}

.task-failure {
    background-color: #f8d7da;
    border-color: #f5c6cb;
}

.task-pending {
    background-color: #fff3cd;
    border-color: #ffeaa7;
}
"""