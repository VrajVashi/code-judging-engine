require('dotenv').config();
const express = require('express');
const { v4: uuidv4 } = require('uuid');
const { SQSClient, SendMessageCommand } = require("@aws-sdk/client-sqs");
// 👇 GetItemCommand added to the DynamoDB imports
const { DynamoDBClient, PutItemCommand, GetItemCommand } = require("@aws-sdk/client-dynamodb"); 

const app = express();
const PORT = 3001;

app.use(express.json());

const dbClient = new DynamoDBClient({ region: process.env.AWS_REGION });
const sqsClient = new SQSClient({ region: process.env.AWS_REGION }); 

// ==========================================
// ROUTE 1: SUBMIT CODE (The Waiter)
// ==========================================
app.post('/submit', async (req, res) => {
    const { userId, problemId, language, code } = req.body;

    if (!userId || !problemId || !language || !code) {
        return res.status(400).json({ error: "Missing required fields." });
    }

    const submissionId = `sub_${uuidv4()}`;
    const createdAt = Date.now();

    const dbCommand = new PutItemCommand({
        TableName: "CodeSubmissions",
        Item: {
            "submissionId": { S: submissionId },
            "userId":       { S: userId },
            "problemId":    { S: problemId },
            "language":     { S: language },
            "code":         { S: code },
            "status":       { S: "PENDING" },
            "createdAt":    { N: createdAt.toString() } 
        }
    });

    try {
        // 1. Save to Database
        await dbClient.send(dbCommand);
        console.log(`\n💾 Saved ${submissionId} to DynamoDB`);

        // 2. Send Ticket to SQS
        const queuePayload = { submissionId, language };
        const sqsCommand = new SendMessageCommand({
            QueueUrl: process.env.SQS_QUEUE_URL,
            MessageBody: JSON.stringify(queuePayload)
        });

        await sqsClient.send(sqsCommand);
        console.log(`🎫 Ticket stabbed onto SQS Rail for ${submissionId}`);

        // 3. Reply to User
        res.status(202).json({ 
            message: "Code submitted successfully. Execution pending.",
            submissionId: submissionId 
        });

    } catch (error) {
        console.error("\n❌ System Error:", error.message);
        res.status(500).json({ error: "Internal Server Error" });
    }
});

// ==========================================
// ROUTE 2: CHECK STATUS (The Delivery)
// ==========================================
app.get('/status/:submissionId', async (req, res) => {
    const { submissionId } = req.params;

    const getCmd = new GetItemCommand({
        TableName: "CodeSubmissions",
        Key: { "submissionId": { S: submissionId } }
    });

    try {
        const dbResponse = await dbClient.send(getCmd);

        // If the ID doesn't exist at all
        if (!dbResponse.Item) {
            return res.status(404).json({ error: "Submission not found." });
        }

        // Format the AWS JSON into clean JSON for the user
        const result = {
            submissionId: dbResponse.Item.submissionId.S,
            status: dbResponse.Item.status.S,
            // If the output exists (meaning it finished), grab it. Otherwise, return null.
            output: dbResponse.Item.output ? dbResponse.Item.output.S : null
        };

        res.status(200).json(result);

    } catch (error) {
        console.error("❌ Database Error:", error.message);
        res.status(500).json({ error: "Failed to fetch status." });
    }
});

// Start the server
app.listen(PORT, () => {
    console.log(`🚀 API Gateway running on http://localhost:${PORT}`);
});