#!/usr/bin/env python3
"""
DynamoDB Streams Demo - Learn how streams capture changes
Real-world use case: Product catalog with inventory tracking
"""

import boto3
import json
import time
import argparse
from datetime import datetime
from decimal import Decimal

# Initialize clients
dynamodb = boto3.resource('dynamodb')
streams_client = boto3.client('dynamodb')

def write_sample_data(table_name):
    """Write sample product data to DynamoDB"""
    table = dynamodb.Table(table_name)

    products = [
        {
            'product_id': 'PROD-001',
            'name': 'Laptop Pro',
            'price': Decimal('1299.99'),
            'stock': 50,
            'category': 'Electronics',
            'timestamp': int(time.time())
        },
        {
            'product_id': 'PROD-002',
            'name': 'USB-C Cable',
            'price': Decimal('19.99'),
            'stock': 500,
            'category': 'Accessories',
            'timestamp': int(time.time())
        }
    ]

    print("\n📝 Writing sample data to DynamoDB...")
    for product in products:
        table.put_item(Item=product)
        print(f"  ✓ Created: {product['name']} ({product['product_id']})")

    # Simulate an update
    print("\n📝 Updating inventory...")
    time.sleep(1)
    table.update_item(
        Key={'product_id': 'PROD-001'},
        UpdateExpression='SET #stock = #stock - :val, #updated = :now',
        ExpressionAttributeNames={'#stock': 'stock', '#updated': 'updated_at'},
        ExpressionAttributeValues={':val': 10, ':now': int(time.time())}
    )
    print("  ✓ Updated: Laptop Pro (stock reduced by 10)")

    return products

def read_stream_data(table_name):
    """Read data from DynamoDB Stream"""
    table = dynamodb.Table(table_name)

    # Get table description to find stream ARN
    table_description = streams_client.describe_table(TableName=table_name)
    stream_arn = table_description['Table']['LatestStreamArn']
    stream_label = table_description['Table']['LatestStreamLabel']

    print(f"\n📊 DynamoDB Stream Information:")
    print(f"  Stream ARN: {stream_arn}")
    print(f"  Stream Label: {stream_label}")

    # Get stream description
    stream_description = streams_client.describe_stream(StreamArn=stream_arn)
    shards = stream_description['StreamDescription']['Shards']

    print(f"  Number of Shards: {len(shards)}")

    # Read from the first shard
    if shards:
        shard_id = shards[0]['ShardId']
        print(f"\n  Reading from Shard: {shard_id}")

        # Get shard iterator
        shard_iterator_response = streams_client.get_shard_iterator(
            StreamArn=stream_arn,
            ShardId=shard_id,
            ShardIteratorType='TRIM_HORIZON'  # Start from oldest records
        )

        shard_iterator = shard_iterator_response['ShardIterator']

        print(f"\n🔍 Stream Records:")
        print("=" * 80)

        record_count = 0
        while shard_iterator:
            # Get records from stream
            records_response = streams_client.get_records(
                ShardIterator=shard_iterator,
                Limit=10
            )

            for record in records_response['Records']:
                record_count += 1
                event_name = record['eventName']  # INSERT, MODIFY, REMOVE
                dynamodb_data = record['dynamodb']

                print(f"\n📌 Record {record_count}:")
                print(f"   Event Type: {event_name}")
                print(f"   Event ID: {record['eventID']}")
                print(f"   Timestamp: {datetime.fromtimestamp(record['eventTimestamp']).isoformat()}")

                if 'Keys' in dynamodb_data:
                    print(f"   Item Key: {json.dumps(dynamodb_data['Keys'], indent=6)}")

                if 'NewImage' in dynamodb_data:
                    print(f"   New Data: {json.dumps(dynamodb_data['NewImage'], indent=6)}")

                if 'OldImage' in dynamodb_data:
                    print(f"   Old Data: {json.dumps(dynamodb_data['OldImage'], indent=6)}")

            shard_iterator = records_response.get('NextShardIterator')

        print("=" * 80)
        print(f"\n✅ Total records in stream: {record_count}")

        if record_count == 0:
            print("⏳ No records yet. Streams take a moment to populate.")
            print("   Try running again in a few seconds.")

def main():
    parser = argparse.ArgumentParser(description='DynamoDB Streams Demo')
    parser.add_argument('--table', default='products-dev', help='DynamoDB table name')
    parser.add_argument('--write-data', action='store_true', help='Write sample data')
    parser.add_argument('--read-stream', action='store_true', help='Read from stream')
    args = parser.parse_args()

    try:
        if args.write_data:
            write_sample_data(args.table)
            print("\n⏳ Waiting for stream to process changes...")
            time.sleep(2)

        if args.read_stream:
            read_stream_data(args.table)

    except Exception as e:
        print(f"\n❌ Error: {str(e)}")
        print("\nMake sure:")
        print("  1. AWS credentials are configured")
        print("  2. DynamoDB table exists")
        print("  3. You have permissions to read DynamoDB and Streams")

if __name__ == '__main__':
    main()
