require('dotenv').config();
const fs = require('fs');
const { exec } = require('child_process');
const { SQSClient, ReceiveMessageCommand, DeleteMessageCommand } = require("@aws-sdk/client-sqs");
// 👇 UpdateItemCommand has been added here!
const { DynamoDBClient, GetItemCommand, UpdateItemCommand } = require("@aws-sdk/client-dynamodb");

const sqsClient = new SQSClient({ region: process.env.AWS_REGION });
const dbClient = new DynamoDBClient({ region: process.env.AWS_REGION });

const QUEUE_URL = process.env.SQS_QUEUE_URL;

const pollQueue = async () => {
    console.log("\n👀 Worker is watching the SQS rail for new tickets...");

    try {
        const receiveCmd = new ReceiveMessageCommand({
            QueueUrl: QUEUE_URL,
            MaxNumberOfMessages: 1,
            WaitTimeSeconds: 20 
        });

        const { Messages } = await sqsClient.send(receiveCmd);

        if (!Messages || Messages.length === 0) {
            return pollQueue();
        }

        const message = Messages[0];
        const payload = JSON.parse(message.Body);
        const { submissionId, language } = payload;
        const receiptHandle = message.ReceiptHandle; 

        console.log(`\n🎫 Snatched ticket off the rail: ${submissionId}`);

        const getCmd = new GetItemCommand({
            TableName: "CodeSubmissions",
            Key: { "submissionId": { S: submissionId } }
        });
        const dbResponse = await dbClient.send(getCmd);
        
        if (!dbResponse.Item || !dbResponse.Item.code) {
            console.log("❌ Could not find code in database for this ID.");
            // We still need to throw away the bad ticket so it doesn't get stuck in an infinite loop!
            await sqsClient.send(new DeleteMessageCommand({ QueueUrl: QUEUE_URL, ReceiptHandle: receiptHandle }));
            return pollQueue();
        }
        
        const userCode = dbResponse.Item.code.S;
        console.log("📥 Downloaded code from database. Preparing sandbox...");

        fs.writeFileSync('temp.cpp', userCode);
        const currentDirectory = process.cwd();
        const dockerCommand = `docker run --rm -v "${currentDirectory}:/app" -w /app gcc sh -c "g++ temp.cpp -o temp_exec && ./temp_exec"`;

        exec(dockerCommand, async (error, stdout, stderr) => {
            console.log("🧹 Container destroyed. Cleaning up...");
            if (fs.existsSync('temp.cpp')) fs.unlinkSync('temp.cpp');
            if (fs.existsSync('temp_exec')) fs.unlinkSync('temp_exec');

            let finalStatus = error ? "COMPILATION_ERROR" : "ACCEPTED";
            let output = error ? stderr.trim() : stdout.trim();

            console.log(`\n✅ Execution finished. Status: ${finalStatus}`);

            // --- 💾 NEW: UPDATE THE DATABASE ---
            console.log("💾 Saving results back to DynamoDB...");
            const updateCmd = new UpdateItemCommand({
                TableName: "CodeSubmissions",
                Key: { "submissionId": { S: submissionId } },
                // AWS reserves the word "status", so we map it to #status
                UpdateExpression: "SET #status = :s, #output = :o",
                ExpressionAttributeNames: { 
                    "#status": "status",
                    "#output": "output"
                },
                ExpressionAttributeValues: { 
                    ":s": { S: finalStatus }, 
                    ":o": { S: output } 
                }
            });
            await dbClient.send(updateCmd);

            // --- 🗑️ NEW: THROW AWAY THE TICKET ---
            const deleteCmd = new DeleteMessageCommand({
                QueueUrl: QUEUE_URL,
                ReceiptHandle: receiptHandle
            });
            await sqsClient.send(deleteCmd);
            console.log("🗑️ Threw away the SQS ticket.");

            // Loop back and wait for the next job!
            pollQueue();
        });

    } catch (err) {
        console.error("❌ Worker Error:", err.message);
        setTimeout(pollQueue, 5000);
    }
};

pollQueue();