#!/usr/bin/env python3
"""
Transaction Data Producer
Simulates e-commerce transactions and sends them to Kinesis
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
STREAM_NAME = "ecommerce-streaming-dev-transactions"
REGION = "us-east-1"

PRODUCTS = [
    {'id': 'prod_1', 'name': 'Wireless Headphones', 'category': 'Electronics', 'price': 79.99},
    {'id': 'prod_2', 'name': 'Smart Watch', 'category': 'Electronics', 'price': 199.99},
    {'id': 'prod_3', 'name': 'Running Shoes', 'category': 'Sports', 'price': 129.99},
    {'id': 'prod_4', 'name': 'Yoga Mat', 'category': 'Sports', 'price': 29.99},
    {'id': 'prod_5', 'name': 'Coffee Maker', 'category': 'Home & Garden', 'price': 89.99},
    {'id': 'prod_6', 'name': 'Desk Lamp', 'category': 'Home & Garden', 'price': 45.99},
    {'id': 'prod_7', 'name': 'Python Book', 'category': 'Books', 'price': 39.99},
    {'id': 'prod_8', 'name': 'Data Engineering Guide', 'category': 'Books', 'price': 49.99},
    {'id': 'prod_9', 'name': 'Bluetooth Speaker', 'category': 'Electronics', 'price': 59.99},
    {'id': 'prod_10', 'name': 'Water Bottle', 'category': 'Sports', 'price': 24.99},
    {'id': 'prod_11', 'name': 'Backpack', 'category': 'Clothing', 'price': 69.99},
    {'id': 'prod_12', 'name': 'Sunglasses', 'category': 'Clothing', 'price': 149.99},
    {'id': 'prod_13', 'name': 'Face Cream', 'category': 'Beauty', 'price': 34.99},
    {'id': 'prod_14', 'name': 'Shampoo Set', 'category': 'Beauty', 'price': 28.99},
    {'id': 'prod_15', 'name': 'Board Game', 'category': 'Toys', 'price': 44.99},
]

PAYMENT_METHODS = ['credit_card', 'debit_card', 'paypal', 'apple_pay', 'google_pay']
STATUSES = ['completed', 'completed', 'completed', 'completed', 'pending', 'failed']  # 80% completed
COUNTRIES = ['US', 'UK', 'CA', 'DE', 'FR', 'IN', 'AU', 'JP']


class TransactionProducer:
    def __init__(self, stream_name: str, region: str):
        self.stream_name = stream_name
        self.kinesis = boto3.client('kinesis', region_name=region)
        self.transactions_sent = 0
        self.total_revenue = 0.0
        self.errors = 0
        
    def generate_transaction(self) -> dict:
        """Generate a single transaction"""
        
        # Select 1-4 products
        num_products = random.choices([1, 2, 3, 4], weights=[50, 30, 15, 5])[0]
        selected_products = random.sample(PRODUCTS, num_products)
        
        # Calculate totals
        items = []
        subtotal = 0.0
        
        for product in selected_products:
            quantity = random.randint(1, 3)
            item_total = product['price'] * quantity
            subtotal += item_total
            
            items.append({
                'product_id': product['id'],
                'product_name': product['name'],
                'category': product['category'],
                'quantity': quantity,
                'unit_price': product['price'],
                'item_total': round(item_total, 2)
            })
        
        # Apply discount (20% chance)
        discount = 0.0
        if random.random() < 0.2:
            discount = round(subtotal * random.uniform(0.05, 0.20), 2)
        
        total = round(subtotal - discount, 2)
        
        transaction = {
            'transaction_id': str(uuid.uuid4()),
            'user_id': f"user_{random.randint(1, 5000)}",
            'session_id': str(uuid.uuid4()),
            'items': items,
            'subtotal': round(subtotal, 2),
            'discount': discount,
            'tax': round(total * 0.08, 2),  # 8% tax
            'total_amount': round(total * 1.08, 2),
            'currency': 'USD',
            'payment_method': random.choice(PAYMENT_METHODS),
            'status': random.choice(STATUSES),
            'country': random.choice(COUNTRIES),
            'city': fake.city(),
            'transaction_timestamp': datetime.utcnow().isoformat() + 'Z'
        }
        
        return transaction
    
    def send_transaction(self, transaction: dict) -> bool:
        """Send transaction to Kinesis"""
        try:
            response = self.kinesis.put_record(
                StreamName=self.stream_name,
                Data=json.dumps(transaction),
                PartitionKey=transaction['user_id']
            )
            
            if response['ResponseMetadata']['HTTPStatusCode'] == 200:
                self.transactions_sent += 1
                if transaction['status'] == 'completed':
                    self.total_revenue += transaction['total_amount']
                return True
            return False
            
        except Exception as e:
            print(f"Error: {e}")
            self.errors += 1
            return False
    
    def run(self, transactions_per_second: float = 1, duration_seconds: int = None):
        """Run the producer"""
        print(f"🚀 Starting Transaction Producer")
        print(f"   Stream: {self.stream_name}")
        print(f"   Rate: {transactions_per_second} transactions/sec")
        print(f"   Duration: {duration_seconds or 'unlimited'} seconds")
        print("-" * 50)
        
        start_time = time.time()
        interval = 1.0 / transactions_per_second
        
        try:
            while True:
                loop_start = time.time()
                
                # Generate and send transaction
                transaction = self.generate_transaction()
                self.send_transaction(transaction)
                
                # Progress update every 5 transactions
                if self.transactions_sent % 5 == 0:
                    elapsed = time.time() - start_time
                    rate = self.transactions_sent / elapsed if elapsed > 0 else 0
                    print(f"💰 Sent: {self.transactions_sent} | Revenue: ${self.total_revenue:,.2f} | Rate: {rate:.2f}/sec")
                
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
        print(f"✅ Total transactions: {self.transactions_sent}")
        print(f"💵 Total revenue: ${self.total_revenue:,.2f}")
        print(f"❌ Total errors: {self.errors}")


def main():
    parser = argparse.ArgumentParser(description='Transaction Producer')
    parser.add_argument('--rate', type=float, default=1, help='Transactions per second')
    parser.add_argument('--duration', type=int, default=None, help='Duration in seconds')
    parser.add_argument('--stream', type=str, default=STREAM_NAME, help='Kinesis stream name')
    parser.add_argument('--region', type=str, default=REGION, help='AWS region')
    
    args = parser.parse_args()
    
    producer = TransactionProducer(args.stream, args.region)
    producer.run(transactions_per_second=args.rate, duration_seconds=args.duration)


if __name__ == '__main__':
    main()
