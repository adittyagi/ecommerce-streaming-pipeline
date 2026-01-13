#!/usr/bin/env python3
"""
Clickstream Data Producer
Simulates user clickstream events and sends them to Kinesis
"""

import json
import random
import uuid
import time
import boto3
from datetime import datetime
from faker import Faker
import argparse

# Initialize
fake = Faker()

# Configuration
STREAM_NAME = "ecommerce-streaming-dev-clickstream"
REGION = "us-east-1"

EVENT_TYPES = [
    'page_view', 'product_view', 'add_to_cart', 
    'remove_from_cart', 'checkout_start', 'purchase',
    'search', 'wishlist_add'
]

CATEGORIES = [
    'Electronics', 'Clothing', 'Home & Garden', 'Sports',
    'Books', 'Toys', 'Beauty', 'Automotive', 'Food', 'Health'
]

DEVICE_TYPES = ['desktop', 'mobile', 'tablet']
BROWSERS = ['Chrome', 'Firefox', 'Safari', 'Edge']
COUNTRIES = ['US', 'UK', 'CA', 'DE', 'FR', 'IN', 'AU', 'JP']

PAGES = [
    '/', '/products', '/product/{}', '/cart',
    '/checkout', '/search', '/category/{}', '/account'
]

# Event weights (more page views, fewer purchases)
EVENT_WEIGHTS = [35, 25, 15, 5, 8, 3, 7, 2]


class ClickstreamProducer:
    def __init__(self, stream_name: str, region: str):
        self.stream_name = stream_name
        self.kinesis = boto3.client('kinesis', region_name=region)
        self.sessions = {}  # Track active sessions
        self.events_sent = 0
        self.errors = 0
        
    def generate_event(self) -> dict:
        """Generate a single clickstream event"""
        
        # 70% chance to use existing session, 30% new session
        if self.sessions and random.random() < 0.7:
            session_id = random.choice(list(self.sessions.keys()))
            user_id = self.sessions[session_id]['user_id']
            device = self.sessions[session_id]['device']
            browser = self.sessions[session_id]['browser']
            country = self.sessions[session_id]['country']
        else:
            session_id = str(uuid.uuid4())
            user_id = f"user_{random.randint(1, 5000)}"
            device = random.choice(DEVICE_TYPES)
            browser = random.choice(BROWSERS)
            country = random.choice(COUNTRIES)
            
            self.sessions[session_id] = {
                'user_id': user_id,
                'device': device,
                'browser': browser,
                'country': country,
                'events': 0
            }
        
        # Increment session events
        self.sessions[session_id]['events'] += 1
        
        # End session after many events
        if self.sessions[session_id]['events'] > 15:
            del self.sessions[session_id]
        
        # Limit active sessions
        if len(self.sessions) > 100:
            oldest = list(self.sessions.keys())[0]
            del self.sessions[oldest]
        
        # Generate event details
        event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0]
        product_id = f"prod_{random.randint(1, 500)}"
        category = random.choice(CATEGORIES)
        
        # Generate page URL
        page = random.choice(PAGES)
        if '{}' in page:
            page = page.format(product_id if 'product' in page else category.lower())
        
        event = {
            'event_id': str(uuid.uuid4()),
            'user_id': user_id,
            'session_id': session_id,
            'event_type': event_type,
            'page_url': page,
            'product_id': product_id if event_type in ['product_view', 'add_to_cart', 'purchase'] else None,
            'category': category,
            'device_type': device,
            'browser': browser,
            'country': country,
            'city': fake.city(),
            'referrer': random.choice(['google.com', 'facebook.com', 'direct', 'email', None]),
            'event_timestamp': datetime.utcnow().isoformat() + 'Z'
        }
        
        return event
    
    def send_event(self, event: dict) -> bool:
        """Send event to Kinesis"""
        try:
            response = self.kinesis.put_record(
                StreamName=self.stream_name,
                Data=json.dumps(event),
                PartitionKey=event['user_id']
            )
            
            if response['ResponseMetadata']['HTTPStatusCode'] == 200:
                self.events_sent += 1
                return True
            return False
            
        except Exception as e:
            print(f"Error: {e}")
            self.errors += 1
            return False
    
    def run(self, events_per_second: int = 5, duration_seconds: int = None):
        """Run the producer"""
        print(f"🚀 Starting Clickstream Producer")
        print(f"   Stream: {self.stream_name}")
        print(f"   Rate: {events_per_second} events/sec")
        print(f"   Duration: {duration_seconds or 'unlimited'} seconds")
        print("-" * 50)
        
        start_time = time.time()
        interval = 1.0 / events_per_second
        
        try:
            while True:
                loop_start = time.time()
                
                # Generate and send event
                event = self.generate_event()
                self.send_event(event)
                
                # Progress update every 10 events
                if self.events_sent % 10 == 0:
                    elapsed = time.time() - start_time
                    rate = self.events_sent / elapsed if elapsed > 0 else 0
                    print(f"📊 Sent: {self.events_sent} | Errors: {self.errors} | Rate: {rate:.1f}/sec | Sessions: {len(self.sessions)}")
                
                # Check duration
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break
                
                # Sleep to maintain rate
                elapsed = time.time() - loop_start
                if elapsed < interval:
                    time.sleep(interval - elapsed)
                    
        except KeyboardInterrupt:
            print("\n⏹️  Stopped by user")
        
        print("-" * 50)
        print(f"✅ Total events sent: {self.events_sent}")
        print(f"❌ Total errors: {self.errors}")


def main():
    parser = argparse.ArgumentParser(description='Clickstream Producer')
    parser.add_argument('--rate', type=int, default=5, help='Events per second')
    parser.add_argument('--duration', type=int, default=None, help='Duration in seconds')
    parser.add_argument('--stream', type=str, default=STREAM_NAME, help='Kinesis stream name')
    parser.add_argument('--region', type=str, default=REGION, help='AWS region')
    
    args = parser.parse_args()
    
    producer = ClickstreamProducer(args.stream, args.region)
    producer.run(events_per_second=args.rate, duration_seconds=args.duration)


if __name__ == '__main__':
    main()
