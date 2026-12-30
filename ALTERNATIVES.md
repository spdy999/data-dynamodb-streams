# DynamoDB Streams vs Alternatives

## What Happens If You DON'T Use Streams?

You'd need to handle these scenarios **manually** using alternative approaches.

---

## Alternative 1: Application-Level Events (Most Common)

Your application code explicitly triggers actions when data changes.

```python
# Example: E-commerce order creation
def create_order(order_data):
    # 1. Write to DynamoDB
    table.put_item(Item=order_data)
    
    # 2. Manually trigger downstream actions
    send_order_confirmation_email(order_data['customer_id'])
    update_inventory(order_data['items'])
    notify_warehouse(order_data['id'])
    update_search_index(order_data['product_ids'])
    log_to_analytics(order_data)
```

### Pros:
✓ Simple and straightforward  
✓ You control exactly when things happen  
✓ Easy to debug (it's in your code)  
✓ No additional AWS services needed  

### Cons:
✗ **Tight coupling** - Your app has to know about every downstream service  
✗ **More code** - Every create/update/delete needs these calls  
✗ **Higher risk** - If email service fails, whole operation fails  
✗ **Scalability issues** - Your app becomes responsible for 10+ integrations  
✗ **Hard to maintain** - Adding new downstream service requires code change + redeploy  
✗ **Not reactive** - Only triggers on writes your app controls  

---

## Alternative 2: Polling (Bad Pattern)

Periodically scan/query the table to find changes.

```python
# Every 30 seconds, check for changes
def poll_for_changes():
    # Get items updated in last minute
    response = table.query(
        KeyConditionExpression='status = :s',
        FilterExpression='updated_at > :time',
        ExpressionAttributeValues={
            ':s': 'new',
            ':time': int(time.time()) - 60
        }
    )
    
    for item in response['Items']:
        process_item(item)
        mark_as_processed(item['id'])
```

### Pros:
✓ Works if you can't change app code  
✓ No AWS dependency  

### Cons:
✗ **Expensive** - Constant DynamoDB reads  
✗ **High latency** - 30-second delays between change and processing  
✗ **Missed events** - Race conditions if polling frequency is wrong  
✗ **Hard to scale** - More items = more scanning needed  
✗ **State management** - Need to track what you've already processed  
✗ **Inefficient** - You're paying for reads whether anything changed  

---

## Alternative 3: Separate Event Bus (Best if not using streams)

Publish events to SNS/SQS/EventBridge when data changes.

```python
def create_order(order_data):
    # 1. Write to DynamoDB
    table.put_item(Item=order_data)
    
    # 2. Publish event to SNS
    sns.publish(
        TopicArn='arn:aws:sns:...:order-events',
        Message=json.dumps({
            'event_type': 'ORDER_CREATED',
            'order_id': order_data['id'],
            'customer_id': order_data['customer_id'],
            'timestamp': int(time.time())
        })
    )
```

### Pros:
✓ Decouples application from downstream services  
✓ Scales well  
✓ Easier to add new subscribers  
✓ Built-in retry/DLQ handling  

### Cons:
✗ **Dual writes** - Update DynamoDB AND publish event (2-step process)  
✗ **Risk of inconsistency** - DynamoDB write succeeds, SNS publish fails (orphaned data)  
✗ **More complex** - Managing two systems  
✗ **Manual in every handler** - Every place you modify data needs this  
✗ **External API calls** - Slower than streams (network latency)  
✗ **Only works for your code** - 3rd party tools can't trigger it  

---

## DynamoDB Streams: What It Does For You

```python
# With Streams, Lambda automatically handles everything
def lambda_handler(event, context):
    for record in event['Records']:
        if record['eventName'] == 'INSERT':
            send_email(record['dynamodb']['NewImage'])
            update_cache(record['dynamodb']['NewImage'])
            # All automatic, no manual publishing needed
```

### Pros:
✓ **Automatic** - Triggered on ANY change to the table  
✓ **Zero latency** - Milliseconds, not seconds/minutes  
✓ **Complete history** - Captures every change  
✓ **Decoupled** - App code doesn't need to know about downstream services  
✓ **Reliable** - At-least-once delivery guarantee  
✓ **Scales automatically** - Handles millions of changes  
✓ **Works with external changes** - Even if 3rd party tool modifies table  
✓ **Cheap** - No polling costs, pay only for actual changes  
✓ **Single source of truth** - All changes go through same pipeline  

### Cons:
✗ **Lambda cold starts** - Slight delay on first invocation (~100ms)  
✗ **Added complexity** - Need Lambda + Stream + permissions  
✗ **AWS-specific** - Tightly coupled to DynamoDB  
✗ **Old records expire** - Stream retention is 24 hours (not long-term audit log)  

---

## Comparison Table

| Aspect | App Code | Polling | Event Bus | Streams |
|--------|----------|---------|-----------|---------|
| **Latency** | Instant | 30s-1m | Instant | <100ms |
| **Cost** | App cost | DynamoDB reads | SNS/SQS | Stream + Lambda |
| **Handles external changes** | ✗ | ✓ | ✗ | ✓ |
| **Decoupled** | ✗ | ✓ | ✓ | ✓ |
| **Reliable** | Depends | ✗ | ✓ | ✓ |
| **Easy to add new handlers** | ✗ | ✓ | ✓ | ✓ |
| **Risk of missed events** | Low | High | Low | None |
| **Complexity** | Low | Medium | Medium | Medium |

---

## Real-World Scenarios

### Scenario 1: New Feature Added (Adding Email Notifications)

**Without Streams (App Code approach):**
- Change code in 5 places where orders are created
- Test all flows
- Deploy
- Risk: Old code paths still exist, inconsistent behavior

**With Streams:**
- Add Lambda function that sends emails
- Connect to existing stream
- Done. Works immediately for ALL past and future changes.

---

### Scenario 2: Database Write Fails Halfway

```python
# Without Streams
def create_order(order_data):
    try:
        table.put_item(Item=order_data)      # ✓ Success
        send_email(order_data)                # ✗ Network error!
        update_inventory(order_data)          # Never executes
        # Order created but inventory not updated = INCONSISTENT STATE
    except Exception as e:
        # What do we do? Delete the order? Customer sees nothing?
        pass
```

```python
# With Streams
def create_order(order_data):
    table.put_item(Item=order_data)  # Just write, nothing else
    # Lambda automatically handles email + inventory
    # If Lambda fails, it retries automatically
    # No manual error handling needed
```

---

### Scenario 3: 3rd Party Tool Modifies Data

**Without Streams:**
- Data sync tool updates DynamoDB directly
- Your app has no idea changes happened
- Cache stays stale
- Search index not updated
- Analytics miss the change

**With Streams:**
- Data sync tool updates DynamoDB
- Stream automatically captures it
- Lambda processes it
- Everything stays in sync
- You don't need to update the data sync tool

---

## When to Use Each Approach

### Use Streams When:
- ✓ You need real-time reactions to data changes
- ✓ Multiple systems need to stay in sync
- ✓ You can't control all code that modifies the table
- ✓ You want decoupled architecture
- ✓ You need audit trails
- ✓ You want automatic scaling

### Use App Code When:
- ✓ Simple app with few integrations
- ✓ You control all database writes
- ✓ Changes are rare
- ✓ Low latency not critical

### Use Polling When:
- ✓ You have no other choice
- ✗ Honestly, almost never use this

### Use Event Bus When:
- ✓ You can't use Streams (non-DynamoDB database)
- ✓ You need event replay/history
- ✓ Using EventBridge for complex routing

---

## TL;DR

| Without Streams | With Streams |
|---|---|
| ❌ Manual event handling everywhere | ✓ Automatic |
| ❌ Risk of missed events | ✓ Guaranteed capture |
| ❌ Tight coupling | ✓ Decoupled |
| ❌ Hard to scale/maintain | ✓ Scales automatically |
| ❌ Slower (seconds/minutes) | ✓ Sub-100ms latency |
| ✓ Simpler setup (if few integrations) | ❌ More AWS infrastructure |

**For production systems:** Streams are almost always worth it.
