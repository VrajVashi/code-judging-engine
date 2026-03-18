require('dotnev').config();
const { SQSClient, createQueueCommand } = require('@aws-sdk/client-sqs');

const sqsClient = new SQSClient({ region: process.env.AWS_REGION });

const createMyQueue = async () => {
    const params = {
        QueueName: "CodeSubmissionsQueue"
    };

    try {
        console.log("Sending build command to AWS SQS...");
        const command = new CreateQueueCommand(params);
        const response = await sqsClient.send(command);
        console.log("✅ Success! Your SQS Queue is ready.");
        console.log("📍 Queue URL:", response.QueueUrl); 
    } catch (error) {
        console.error("❌ Failed to create queue:", error.message);
    }
};

createMyQueue();