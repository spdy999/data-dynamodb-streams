# Code Examples: With vs Without Streams

## Real-World Example: E-Commerce Marketplace

### Use Case: When a seller updates product price

---

## Approach 1: Without Streams (Application Code)

```python
# Every place in your codebase that updates products needs this
def update_product_price(product_id, new_price):
    """Update product price and trigger all side effects"""
    
    # 1. Update database
    table.update_item(
        Key={'product_id': product_id},
        UpdateExpression='SET #price = :p',
        ExpressionAttributeNames={'#price': 'price'},
        ExpressionAttributeValues={':p': new_price}
    )
    
    # 2. Update search index
    elasticsearch.update_document(
        index='products',
        id=product_id,
        body={'price': new_price}
    )
    
    # 3. Invalidate cache
    redis.delete(f'product:{product_id}')
    
    # 4. Notify customers
    customer_list = get_customers_who_favorited(product_id)
    for customer_id in customer_list:
        sns.publish(
            TopicArn=f'arn:aws:sns:...:customer-{customer_id}',
            Message=f'Price dropped to ${new_price}!'
        )
    
    # 5. Log for analytics
    kinesis.put_record(
        StreamName='product-events',
        Data=json.dumps({
            'event': 'PRICE_CHANGED',
            'product_id': product_id,
            'new_price': new_price,
            'timestamp': time.time()
        })
    )
```

### Problems with this approach:

1. **What if Elasticsearch is down?**
   ```python
   # Option A: Fail the whole request
   # ✗ Bad: Users can't update prices
   
   # Option B: Ignore the error
   # ✗ Bad: Search results out of sync
   
   # Option C: Retry logic
   # Complex, error-prone
   ```

2. **Multiple engineers adding code here**
   ```
   Day 1: Add email notifications
   Day 3: Add SMS notifications
   Day 7: Add webhook to Shopify
   Day 14: Add audit log to S3
   
   Every time: Change this function, test it, deploy
   ```

3. **What if admin panel also updates prices?**
   ```python
   # Admin panel code
   def admin_update_price(product_id, new_price):
       table.update_item(...)
       # Oops, did we add all the side effects here too?
       # Probably not!
   ```

4. **Tests are complex**
   ```python
   def test_update_product_price():
       # Need to mock: ES, Redis, SNS, Kinesis
       # 200+ lines of setup
       # Slow tests
       # Fragile (breaks if you add another service)
   ```

---

## Approach 2: Without Streams (Event Bus / SNS)

```python
def update_product_price(product_id, new_price):
    """Just update the database and publish an event"""
    
    # 1. Update DynamoDB
    table.update_item(
        Key={'product_id': product_id},
        UpdateExpression='SET #price = :p',
        ExpressionAttributeNames={'#price': 'price'},
        ExpressionAttributeValues={':p': new_price}
    )
    
    # 2. Publish event
    sns.publish(
        TopicArn='arn:aws:sns:...:product-events',
        Message=json.dumps({
            'event': 'PRICE_CHANGED',
            'product_id': product_id,
            'new_price': new_price
        })
    )
```

### Separate subscribers:

```python
# service-search-sync/handler.py
def handle_price_change(event, context):
    message = json.loads(event['Records'][0]['Sns']['Message'])
    elasticsearch.update_document(
        index='products',
        id=message['product_id'],
        body={'price': message['new_price']}
    )

# service-cache-sync/handler.py
def handle_price_change(event, context):
    message = json.loads(event['Records'][0]['Sns']['Message'])
    redis.delete(f"product:{message['product_id']}")

# service-notifications/handler.py
def handle_price_change(event, context):
    message = json.loads(event['Records'][0]['Sns']['Message'])
    customers = get_customers_who_favorited(message['product_id'])
    for customer_id in customers:
        send_notification(customer_id, f"Price: ${message['new_price']}")

# service-analytics/handler.py
def handle_price_change(event, context):
    message = json.loads(event['Records'][0]['Sns']['Message'])
    kinesis.put_record(
        StreamName='product-events',
        Data=json.dumps(message)
    )
```

### Pros:
✓ Decoupled - each service is independent  
✓ Easy to add new subscribers  
✓ Scales well  

### Cons:
✗ **Still dual-write risk:**
   ```python
   # DynamoDB write succeeds
   table.update_item(...)  # ✓
   
   # SNS publish fails (network error)
   sns.publish(...)        # ✗ Network timeout!
   
   # Result: Price updated but no one knows
   # Cache stays stale, search not updated
   ```

✗ Only works for writes your app controls  
✗ Need manual event publishing everywhere  

---

## Approach 3: WITH DynamoDB Streams (Best Practice)

```python
def update_product_price(product_id, new_price):
    """Just update the database. That's it."""
    table.update_item(
        Key={'product_id': product_id},
        UpdateExpression='SET #price = :p',
        ExpressionAttributeNames={'#price': 'price'},
        ExpressionAttributeValues={':p': new_price}
    )
    # Done. Streams automatically handle everything.
```

### Single Lambda handler for everything:

```python
# lambda/process-product-changes.py
def lambda_handler(event, context):
    """Processes ANY change to products table"""
    
    for record in event['Records']:
        if record['eventName'] != 'MODIFY':
            continue
        
        product_id = record['dynamodb']['Keys']['product_id']['S']
        new_image = record['dynamodb']['NewImage']
        old_image = record['dynamodb']['OldImage']
        
        # Detect what changed
        if new_image.get('price') != old_image.get('price'):
            new_price = new_image['price']['N']
            
            # 1. Update search
            elasticsearch.update_document(
                index='products',
                id=product_id,
                body={'price': new_price}
            )
            
            # 2. Clear cache
            redis.delete(f"product:{product_id}")
            
            # 3. Notify customers
            customers = get_customers_who_favorited(product_id)
            for cust_id in customers:
                send_notification(
                    cust_id,
                    f"Price dropped to ${new_price}!"
                )
            
            # 4. Analytics
            kinesis.put_record(
                StreamName='product-events',
                Data=json.dumps({
                    'product_id': product_id,
                    'old_price': old_image['price']['N'],
                    'new_price': new_price
                })
            )
```

### Advantages:

✓ **No dual-write problem** - DynamoDB write = single operation, stream captures it automatically  
✓ **Always consistent** - If change is in DynamoDB, it's in the stream  
✓ **Works with external changes** - Even if admin panel or 3rd party tool updates the table  
✓ **Single Lambda processes everything** - All side effects in one place  
✓ **Easy to test** - Mock the stream event, test your logic  

```python
# Test is simple
def test_price_update():
    # Just test your Lambda handler
    event = {
        'Records': [{
            'eventName': 'MODIFY',
            'dynamodb': {
                'Keys': {'product_id': {'S': 'PROD-001'}},
                'OldImage': {'price': {'N': '99'}},
                'NewImage': {'price': {'N': '79'}}
            }
        }]
    }
    
    result = lambda_handler(event, {})
    
    # Verify: ES updated, cache cleared, notification sent
    assert elasticsearch_called
    assert redis_cleared
    assert notification_sent
```

---

## Scenario: Adding a New Requirement

**Requirement:** "We need to log all price changes to S3 for compliance"

### Without Streams (App Code):
```python
# Find update_product_price() function
# Add S3 logging code
# Test it
# Deploy
# Hope nothing broke
# Someone else also updates prices and forgets to add this
```

### Without Streams (Event Bus):
```python
# Create new Lambda: service-compliance/handler.py
# Subscribe it to SNS topic
# Deploy
# But: Works only for future changes
# Old code paths still don't publish events
# Takes time to ensure all paths publish
```

### With Streams:
```python
# Add 5 lines to existing Lambda handler:
s3.put_object(
    Bucket='price-audit',
    Key=f'{product_id}/{timestamp}',
    Body=json.dumps({'old': old_price, 'new': new_price})
)
# Deploy
# Automatically works for ALL changes, past and future
```

---

## Performance Comparison

### Latency (price change → cache updated)

```
App Code:           0ms     (inline)
                    ↓
                    Elasticsearch update
                    ↓
                    Redis clear
                    ↓
                    SNS publish
                    ↓
                    Request completes       ~500ms total

Event Bus (SNS):    0ms     (DynamoDB write)
                    ↓
                    SNS publish             ~100ms
                    ↓
                    Lambda invoked          ~50ms
                    ↓
                    ES/Redis/Kinesis        ~300ms
                    ↓
                    Subscribers complete    ~500ms total

Streams:            0ms     (DynamoDB write)
                    ↓
                    DynamoDB captures stream ~10ms
                    ↓
                    Lambda automatically invoked ~50ms
                    ↓
                    All side effects        ~200ms
                    ↓
                    Complete                ~260ms total
```

**Key difference:** 
- App Code: User waits for everything (500ms)
- Streams: User only waits for DB write (< 50ms), Lambda handles rest asynchronously

---

## Cost Comparison

### Monthly: 100,000 price updates

| Approach | Cost |
|----------|------|
| App Code + ES/Redis/SNS | ~$150 (all external API calls from EC2/Lambda) |
| Event Bus | ~$5 SNS + $50 Lambda executions = ~$55 |
| **Streams** | **~$1 Streams + $30 Lambda = ~$31** |

Streams are cheapest because:
- No polling
- No external API calls for publishing events
- DynamoDB Streams are virtually free ($0.02 per 100k reads)

