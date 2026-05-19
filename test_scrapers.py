#!/usr/bin/env python3
import asyncio
import aiohttp
import json
import sys
import os

# Add the current directory to Python path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from app import (
    fetch_mercari, fetch_bunjang, fetch_paypay, 
    fetch_fril, fetch_yahoo_auctions, HEADERS
)

async def test_all_platforms():
    """Test all scraping functions with a simple keyword"""
    keyword = "nintendo"  # Try a more common keyword
    print(f"Testing all platforms with keyword: {keyword}")
    print("=" * 50)
    
    # Create session with longer timeouts for testing
    connector = aiohttp.TCPConnector(limit=10, ssl=False, force_close=True)
    timeout = aiohttp.ClientTimeout(total=30, connect=10)
    
    async with aiohttp.ClientSession(
        connector=connector, 
        timeout=timeout,
        headers=HEADERS
    ) as session:
        
        # Test each platform
        platforms = {
            "Mercari": fetch_mercari,
            "Bunjang": fetch_bunjang, 
            "PayPay": fetch_paypay,
            "Fril": fetch_fril,
            "Yahoo Auctions": fetch_yahoo_auctions
        }
        
        for name, fetcher in platforms.items():
            try:
                print(f"\n🔍 Testing {name}...")
                results = await fetcher(session, keyword)
                print(f"✅ {name}: Found {len(results)} items")
                if results:
                    print(f"   First item: {results[0].get('title', 'N/A')}")
                    print(f"   Price: {results[0].get('price', 'N/A')}")
                else:
                    print(f"   ⚠️  No items found")
            except Exception as e:
                print(f"❌ {name}: Error - {str(e)}")

if __name__ == "__main__":
    asyncio.run(test_all_platforms())
