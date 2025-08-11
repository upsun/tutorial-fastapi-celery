#!/usr/bin/env python3
"""
Flower monitoring dashboard startup script
"""

import os
import sys
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def main():
    """Start Flower with custom configuration"""
    
    # Set environment variables for Flower
    os.environ.setdefault('FLOWER_PORT', os.getenv('PORT', '5555'))
    os.environ.setdefault('FLOWER_ADDRESS', '0.0.0.0')
    
    # Import and configure Celery app
    from tasks import app
    
    # Start Flower
    try:
        from flower.command import FlowerCommand
        from flower.utils.misc import abs_path
        
        # Configure Flower command
        flower_cmd = FlowerCommand()
        
        # Basic configuration
        options = {
            'broker': app.broker_connection().as_uri(),
            'port': int(os.getenv('PORT', 5555)),
            'address': '0.0.0.0',
            'conf': abs_path('flowerconfig.py'),
            'basic_auth': os.getenv('FLOWER_BASIC_AUTH', ''),
            'url_prefix': os.getenv('FLOWER_URL_PREFIX', ''),
            'db': os.getenv('FLOWER_DB_URL', 'sqlite:///flower.db'),
            'persistent': True,
            'max_tasks': int(os.getenv('FLOWER_MAX_TASKS', '10000')),
            'auto_refresh': True,
            'enable_events': True,
            'tasks_columns': 'name,uuid,state,args,kwargs,result,received,started,timestamp,runtime,worker',
        }
        
        # Remove empty options
        options = {k: v for k, v in options.items() if v}
        
        print(f"Starting Flower monitoring dashboard on port {options['port']}")
        print(f"Broker: {options['broker']}")
        print(f"Dashboard URL: http://localhost:{options['port']}")
        
        # Apply options to flower command
        for key, value in options.items():
            setattr(flower_cmd.options, key, value)
        
        # Start Flower
        flower_cmd.run()
        
    except ImportError:
        print("Flower is not installed. Please install it with: pip install flower")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\nShutting down Flower monitoring dashboard...")
        sys.exit(0)
    except Exception as e:
        print(f"Failed to start Flower: {e}")
        sys.exit(1)

if __name__ == '__main__':
    main()