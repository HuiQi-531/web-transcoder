import { spawn } from "node:child_process";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { GetCommand, UpdateCommand } from "@aws-sdk/lib-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { GetObjectCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { DeleteMessageCommand, ReceiveMessageCommand, SQSClient } from "@aws-sdk/client-sqs";

const region = process.env.AWS_REGION || "ap-southeast-2";
const jobsTable = process.env.JOBS_TABLE;
const inputBucket = process.env.INPUT_BUCKET;
const outputBucket = process.env.OUTPUT_BUCKET;
const queueUrl = process.env.QUEUE_URL;
const ttlSeconds = Number(process.env.TTL_SECONDS || 7200);

const ddb = DynamoDBDocumentClient.from(new DynamoDBClient({ region }));
const s3 = new S3Client({ region });
const sqs = new SQSClient({ region });

async function main() {
  console.log("Transcoder worker waiting for jobs");
  while (true) {
    const response = await sqs.send(new ReceiveMessageCommand({
      QueueUrl: queueUrl,
      MaxNumberOfMessages: 1,
      WaitTimeSeconds: 20,
      VisibilityTimeout: 900,
      MessageSystemAttributeNames: ["ApproximateReceiveCount"],
    }));
    const message = response.Messages?.[0];
    if (!message) continue;
    try {
      await processMessage(message);
      await sqs.send(new DeleteMessageCommand({
        QueueUrl: queueUrl,
        ReceiptHandle: message.ReceiptHandle,
      }));
    } catch (error) {
      console.error("Job failed:", error);
      const jobId = readJobId(message);
      const receiveCount = Number(message.Attributes?.ApproximateReceiveCount || 1);
      if (jobId && receiveCount >= 3) await markFailed(jobId, error.message);
    }
  }
}

async function processMessage(message) {
  const jobId = readJobId(message);
  const job = await loadJob(jobId);
  if (job.status === "READY" && job.expiresAt > new Date().toISOString()) return;

  await setProtection(true);
  const workDir = await mkdtemp(join(tmpdir(), "transcode-"));
  try {
    await updateStatus(jobId, "RUNNING");
    const inputPath = join(workDir, "input");
    const outputPath = join(workDir, "output.mp4");
    const object = await s3.send(new GetObjectCommand({ Bucket: inputBucket, Key: job.inputKey }));
    await pipeline(object.Body, createWriteStream(inputPath));
    await runFfmpeg(inputPath, outputPath);

    const outputKey = `outputs/${jobId}.mp4`;
    const expiresAt = new Date(Date.now() + ttlSeconds * 1000).toISOString();
    await s3.send(new PutObjectCommand({
      Bucket: outputBucket,
      Key: outputKey,
      Body: createReadStream(outputPath),
      ContentType: "video/mp4",
      CacheControl: "public, max-age=7200",
    }));
    await ddb.send(new UpdateCommand({
      TableName: jobsTable,
      Key: { jobId },
      UpdateExpression: "SET #status = :ready, outputKey = :output, expiresAt = :expires, updatedAt = :now REMOVE #error",
      ExpressionAttributeNames: { "#status": "status", "#error": "error" },
      ExpressionAttributeValues: {
        ":ready": "READY",
        ":output": outputKey,
        ":expires": expiresAt,
        ":now": new Date().toISOString(),
      },
    }));
  } finally {
    await rm(workDir, { recursive: true, force: true });
    await setProtection(false);
  }
}

function runFfmpeg(inputPath, outputPath) {
  return new Promise((resolve, reject) => {
    const child = spawn("ffmpeg", [
      "-y",
      "-i", inputPath,
      "-c:v", "libx264",
      "-preset", "veryfast",
      "-crf", "23",
      "-c:a", "aac",
      "-movflags", "+faststart",
      outputPath,
    ]);
    let stderr = "";
    child.stderr.on("data", (chunk) => {
      stderr = `${stderr}${chunk}`.slice(-4000);
    });
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) resolve();
      else reject(new Error(`ffmpeg exited ${code}: ${stderr}`));
    });
  });
}

async function setProtection(enabled) {
  if (!process.env.ECS_AGENT_URI) return;
  try {
    const response = await fetch(`${process.env.ECS_AGENT_URI}/task-protection/v1/state`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ProtectionEnabled: enabled, ExpiresInMinutes: 20 }),
    });
    if (!response.ok) console.error("Task protection was not changed", response.status);
  } catch (error) {
    console.error("Task protection is unavailable", error.message);
  }
}

function readJobId(message) {
  const body = JSON.parse(message.Body || "{}");
  if (!body.jobId) throw new Error("Queue message has no job id.");
  return body.jobId;
}

async function loadJob(jobId) {
  const result = await ddb.send(new GetCommand({ TableName: jobsTable, Key: { jobId } }));
  if (!result.Item) throw new Error(`Job ${jobId} was not found.`);
  return result.Item;
}

async function updateStatus(jobId, status) {
  await ddb.send(new UpdateCommand({
    TableName: jobsTable,
    Key: { jobId },
    UpdateExpression: "SET #status = :status, updatedAt = :now",
    ExpressionAttributeNames: { "#status": "status" },
    ExpressionAttributeValues: { ":status": status, ":now": new Date().toISOString() },
  }));
}

async function markFailed(jobId, message) {
  await ddb.send(new UpdateCommand({
    TableName: jobsTable,
    Key: { jobId },
    UpdateExpression: "SET #status = :failed, #error = :error, updatedAt = :now",
    ExpressionAttributeNames: { "#status": "status", "#error": "error" },
    ExpressionAttributeValues: {
      ":failed": "FAILED",
      ":error": message.slice(0, 500),
      ":now": new Date().toISOString(),
    },
  }));
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
