const AWS = require('aws-sdk');
const sns = new AWS.SNS();

exports.handler = async (event) => {
  console.log('Received DynamoDB Stream event:', JSON.stringify(event, null, 2));

  for (const record of event.Records) {
    try {
      const eventName = record.eventName; // INSERT, MODIFY, REMOVE
      const dynamodb = record.dynamodb;

      // Extract order data from stream record
      const newImage = dynamodb.NewImage;
      const oldImage = dynamodb.OldImage;

      let message = '';
      let subject = '';

      switch (eventName) {
        case 'INSERT':
          const orderId = newImage.order_id.S;
          const customerId = newImage.customer_id.S;
          const amount = newImage.amount ? newImage.amount.N : 'N/A';

          subject = `New Order Received: ${orderId}`;
          message = `
            A new order has been created!

            Order ID: ${orderId}
            Customer ID: ${customerId}
            Amount: $${amount}
            Created At: ${newImage.created_at.N}
          `;
          break;

        case 'MODIFY':
          const modifiedOrderId = newImage.order_id.S;
          const oldStatus = oldImage.status ? oldImage.status.S : 'Unknown';
          const newStatus = newImage.status ? newImage.status.S : 'Unknown';

          subject = `Order Updated: ${modifiedOrderId}`;
          message = `
            An order has been updated!

            Order ID: ${modifiedOrderId}
            Previous Status: ${oldStatus}
            New Status: ${newStatus}
            Updated At: ${newImage.created_at.N}
          `;
          break;

        case 'REMOVE':
          const removedOrderId = newImage ? newImage.order_id.S : oldImage.order_id.S;

          subject = `Order Removed: ${removedOrderId}`;
          message = `
            An order has been removed from the system.

            Order ID: ${removedOrderId}
          `;
          break;
      }

      // Publish to SNS Topic
      if (message) {
        const params = {
          TopicArn: process.env.SNS_TOPIC_ARN,
          Subject: subject,
          Message: message
        };

        const result = await sns.publish(params).promise();
        console.log(`Successfully published notification for order event (${eventName}):`, result.MessageId);
      }

    } catch (error) {
      console.error('Error processing stream record:', error);
      // In production, you might want to handle this differently
      throw error;
    }
  }

  return {
    statusCode: 200,
    body: JSON.stringify({ message: 'Stream records processed successfully' })
  };
};
