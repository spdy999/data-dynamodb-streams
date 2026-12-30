#!/usr/bin/env python3
"""
DynamoDB Streams Concepts - Local Learning Demo
Explains what streams capture and how they work
"""

import json
from datetime import datetime
from decimal import Decimal

def demo_stream_event_structure():
    """
    Show what real DynamoDB Stream events look like
    """

    print("\n" + "="*80)
    print("🎓 DynamoDB Streams - Real-World Learning")
    print("="*80)

    print("\n📚 What are DynamoDB Streams?")
    print("""
    DynamoDB Streams capture item-level changes in your table:
    - INSERT: New item added to table
    - MODIFY: Existing item updated
    - REMOVE: Item deleted from table

    Real-world use cases:
    ✓ Trigger Lambda functions on database changes
    ✓ Replicate data to other databases (Elasticsearch, S3)
    ✓ Create audit logs for compliance
    ✓ Send notifications to users about updates
    ✓ Update search indexes in real-time
    ✓ Feed event streams to Apache Kafka/Kinesis
    ✓ Synchronize caches when data changes
    """)

    # Example 1: INSERT event
    insert_event = {
        'eventID': '1',
        'eventVersion': '1.0',
        'dynamodb': {
            'Keys': {
                'product_id': {'S': 'PROD-001'}
            },
            'NewImage': {
                'product_id': {'S': 'PROD-001'},
                'name': {'S': 'Laptop Pro'},
                'price': {'N': '1299.99'},
                'stock': {'N': '50'},
                'category': {'S': 'Electronics'},
                'created_at': {'N': str(int(datetime.now().timestamp()))}
            }
        },
        'eventName': 'INSERT',
        'eventSource': 'aws:dynamodb',
        'awsRegion': 'us-east-1'
    }

    print("\n1️⃣  INSERT Event (New product added)")
    print("-" * 80)
    print(json.dumps(insert_event, indent=2))

    # Example 2: MODIFY event
    modify_event = {
        'eventID': '2',
        'eventVersion': '1.0',
        'dynamodb': {
            'Keys': {
                'product_id': {'S': 'PROD-001'}
            },
            'OldImage': {
                'product_id': {'S': 'PROD-001'},
                'stock': {'N': '50'}
            },
            'NewImage': {
                'product_id': {'S': 'PROD-001'},
                'stock': {'N': '40'},  # Stock reduced by 10
                'last_updated': {'N': str(int(datetime.now().timestamp()))}
            }
        },
        'eventName': 'MODIFY',
        'eventSource': 'aws:dynamodb',
        'awsRegion': 'us-east-1'
    }

    print("\n\n2️⃣  MODIFY Event (Inventory updated)")
    print("-" * 80)
    print(json.dumps(modify_event, indent=2))

    # Example 3: REMOVE event
    remove_event = {
        'eventID': '3',
        'eventVersion': '1.0',
        'dynamodb': {
            'Keys': {
                'product_id': {'S': 'PROD-001'}
            },
            'OldImage': {
                'product_id': {'S': 'PROD-001'},
                'name': {'S': 'Laptop Pro'},
                'price': {'N': '1299.99'}
            }
        },
        'eventName': 'REMOVE',
        'eventSource': 'aws:dynamodb',
        'awsRegion': 'us-east-1'
    }

    print("\n\n3️⃣  REMOVE Event (Product discontinued)")
    print("-" * 80)
    print(json.dumps(remove_event, indent=2))

    # Stream settings explained
    print("\n\n⚙️  DynamoDB Stream Settings")
    print("-" * 80)
    print("""
    stream_view_type options:

    1. NEW_IMAGE
       - Returns only the new state after the item was modified
       - Use when: You only care about the final state
       - Example: Updating a cache with latest data

    2. OLD_IMAGE
       - Returns only the old state before the item was modified
       - Use when: You need to audit what changed
       - Example: Compliance tracking

    3. NEW_AND_OLD_IMAGES (Most useful!)
       - Returns both old and new states
       - Use when: You need to see exactly what changed
       - Example: Audit logs, notifications ("Price changed from $X to $Y")

    4. KEYS_ONLY
       - Returns only the key attributes
       - Use when: You want to lookup changes from the table
       - Example: Trigger downstream processing without duplicating data
    """)

    # How Lambda processes streams
    print("\n\n⚡ How Lambda Processes Streams (in production)")
    print("-" * 80)
    print("""
    1. You enable Stream on DynamoDB table (view type: NEW_AND_OLD_IMAGES)

    2. Lambda event source mapping connects:
       DynamoDB Stream -> Lambda Function

    3. When items change in DynamoDB:
       - Stream captures the change
       - Lambda is invoked with a batch of records (up to 100)
       - Your function processes and reacts to changes

    4. Example Lambda handler (what we couldn't deploy):

       def handler(event, context):
           for record in event['Records']:
               event_type = record['eventName']  # INSERT, MODIFY, REMOVE
               new_data = record['dynamodb'].get('NewImage')
               old_data = record['dynamodb'].get('OldImage')

               if event_type == 'INSERT':
                   # Send welcome email
                   send_notification(f"New product: {new_data['name']}")

               elif event_type == 'MODIFY':
                   # Check what changed
                   if new_data['stock'] != old_data['stock']:
                       update_cache(new_data['product_id'])

               elif event_type == 'REMOVE':
                   # Cleanup
                   delete_from_search_index(new_data['product_id'])
    """)

    # Real-world example
    print("\n\n🌍 Real-World Example: E-Commerce Product Catalog")
    print("-" * 80)
    print("""
    When a seller updates a product price:

    1. Web app calls DynamoDB UpdateItem
       product_id=PROD-001, price=$99 -> $79

    2. Stream captures MODIFY event:
       OldImage: {price: 99}
       NewImage: {price: 79}

    3. Lambda automatically processes this:
       - Update Elasticsearch index for search
       - Send push notification to customers who favorited it
       - Update Redis cache
       - Log to Kinesis for analytics
       - Update S3 for backup
       - All INSTANTLY! No polling needed.

    Benefits:
    ✓ Real-time processing (milliseconds)
    ✓ Automatic - no manual queue checking
    ✓ At-least-once delivery guarantee
    ✓ Scales automatically
    """)

    print("\n" + "="*80)
    print("Next steps:")
    print("1. Fix region/permissions and deploy Lambda in AWS")
    print("2. Make a change to your DynamoDB table")
    print("3. Watch Lambda process it in real-time")
    print("4. Check CloudWatch logs to see event details")
    print("="*80 + "\n")

if __name__ == '__main__':
    demo_stream_event_structure()
