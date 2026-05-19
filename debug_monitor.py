#!/usr/bin/env python3
import asyncio
import sys
import os
import time
import threading

# Add to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from app import run_monitor_cycle, PLATFORM_FETCHERS

async def test_monitor_cycle():
    """Test the monitor cycle directly"""
    print("Testing monitor cycle...")
    keywords = ["nintendo"]
    
    try:
        await run_monitor_cycle(keywords)
        print("✅ Monitor cycle completed successfully")
    except Exception as e:
        print(f"❌ Monitor cycle failed: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(test_monitor_cycle())
